"""Zero-mock unit tests for runtime.api router mounting and runtime.worker trigger validation."""

from __future__ import annotations

from typing import cast

import pytest
from fastapi import APIRouter, FastAPI
from fastapi.testclient import TestClient
from temporalio import workflow

from connections import ConnectionRepositoryPort
from runtime import CallableRef, ModuleManifest, StreamTriggerSpec
from runtime.api import ApiModuleSpec, mount_module_routers, resolve_api_modules
from runtime.worker import (
    RuntimeContext,
    WorkerModuleBundle,
    WorkerModuleSpec,
    resolve_worker_modules,
    validate_stream_triggers_against_catalog,
)
from temporal import StreamDispatchMode, WorkflowCatalog, WorkflowTaskQueue, workflow_tier

_NOT_CALLABLE_TARGET = "not-a-function"


def _sample_api_factory() -> ApiModuleSpec:
    return ApiModuleSpec(name="alpha")


def _bad_return_factory() -> str:
    return "wrong"


def _sample_worker_factory() -> WorkerModuleSpec:
    return WorkerModuleSpec(
        name="alpha",
        build_bundle=lambda _ctx: WorkerModuleBundle(module_name="alpha"),
    )


@workflow_tier(WorkflowTaskQueue.CRITICAL)
@workflow.defn(name="demo.BurstWorkflow")
class _DemoBurstWorkflow:
    @workflow.run
    async def run(self) -> str:
        return "ok"


def _make_api_spec(
    name: str,
    route_path: str,
    *,
    include_in_schema: bool = True,
    duplicate_route: bool = False,
) -> ApiModuleSpec:
    router = APIRouter()

    @router.get(route_path, include_in_schema=include_in_schema)
    async def _endpoint() -> dict[str, str]:
        return {"module": name}

    if duplicate_route:

        @router.get(route_path, include_in_schema=include_in_schema)
        async def _dup() -> dict[str, str]:
            return {"module": name}

    return ApiModuleSpec(name=name, routers=(router,))


@pytest.mark.unit
def test_mount_module_routers_serves_non_conflicting_route() -> None:
    app = FastAPI()
    mount_module_routers(app, (_make_api_spec("alpha", "/api/v1/alpha/ping"),))
    resp = TestClient(app).get("/api/v1/alpha/ping")
    assert resp.status_code == 200
    assert resp.json() == {"module": "alpha"}


@pytest.mark.unit
def test_mount_module_routers_fails_closed_on_hidden_route_collision() -> None:
    app = FastAPI()

    @app.get("/healthz", include_in_schema=False)
    async def _health() -> dict[str, str]:
        return {"status": "ok"}

    spec = _make_api_spec("alpha", "/healthz", include_in_schema=False)
    with pytest.raises(ValueError, match="conflicting HTTP routes"):
        mount_module_routers(app, (spec,))


@pytest.mark.unit
def test_mount_module_routers_fails_closed_on_renamed_path_param_collision() -> None:
    app = FastAPI()
    core_router = APIRouter(prefix="/api/v1")

    @core_router.get("/items/{id}")
    async def _core_item(id: str) -> dict[str, str]:
        return {"id": id}

    app.include_router(core_router)
    with pytest.raises(ValueError, match="conflicting HTTP routes"):
        mount_module_routers(app, (_make_api_spec("alpha", "/api/v1/items/{item_id}"),))


@pytest.mark.unit
def test_mount_module_routers_fails_closed_on_intra_router_duplicate() -> None:
    app = FastAPI()
    spec = _make_api_spec("alpha", "/api/v1/dup", duplicate_route=True)
    with pytest.raises(ValueError, match="conflicting HTTP routes"):
        mount_module_routers(app, (spec,))


@pytest.mark.unit
def test_validate_stream_triggers_accepts_registered_workflow_on_matching_tier() -> None:
    catalog = WorkflowCatalog.from_workflows((_DemoBurstWorkflow,))
    trigger = StreamTriggerSpec(
        trigger_name="demo_burst",
        topic="demo.burst.v1",
        consumer_group="g-demo",
        workflow_type_name="demo.BurstWorkflow",
        task_queue=WorkflowTaskQueue.CRITICAL,
        dispatch_mode=StreamDispatchMode.EXECUTE_SYNC,
    )
    manifest = ModuleManifest(name="demo", stream_triggers=(trigger,))
    validated = validate_stream_triggers_against_catalog((manifest,), catalog)
    assert validated == {"demo_burst": trigger}


@pytest.mark.unit
def test_validate_stream_triggers_rejects_unregistered_workflow() -> None:
    catalog = WorkflowCatalog.from_workflows((_DemoBurstWorkflow,))
    trigger = StreamTriggerSpec(
        trigger_name="missing_wf",
        topic="demo.burst.v1",
        consumer_group="g-demo",
        workflow_type_name="demo.UnknownWorkflow",
        task_queue=WorkflowTaskQueue.CRITICAL,
    )
    manifest = ModuleManifest(name="demo", stream_triggers=(trigger,))
    with pytest.raises(ValueError, match="unregistered workflow"):
        validate_stream_triggers_against_catalog((manifest,), catalog)


@pytest.mark.unit
def test_validate_stream_triggers_rejects_mismatched_task_queue() -> None:
    catalog = WorkflowCatalog.from_workflows((_DemoBurstWorkflow,))
    trigger = StreamTriggerSpec(
        trigger_name="wrong_tier",
        topic="demo.burst.v1",
        consumer_group="g-demo",
        workflow_type_name="demo.BurstWorkflow",
        task_queue=WorkflowTaskQueue.DEFAULT,
    )
    manifest = ModuleManifest(name="demo", stream_triggers=(trigger,))
    with pytest.raises(ValueError, match="registered on 'critical'"):
        validate_stream_triggers_against_catalog((manifest,), catalog)


@pytest.mark.unit
def test_resolve_api_modules_validates_factory_contract() -> None:
    this_mod = __name__
    ok_manifest = ModuleManifest(
        name="alpha",
        api_module_factory=CallableRef(this_mod, "_sample_api_factory"),
    )
    no_api = ModuleManifest(name="worker_only")
    resolved = resolve_api_modules((no_api, ok_manifest))
    assert len(resolved) == 1
    assert resolved[0].name == "alpha"

    with pytest.raises(RuntimeError, match="Failed to load API module factory"):
        resolve_api_modules(
            (ModuleManifest(name="alpha", api_module_factory=CallableRef("no.such.mod", "fn")),)
        )

    with pytest.raises(RuntimeError, match="not callable"):
        resolve_api_modules(
            (
                ModuleManifest(
                    name="alpha",
                    api_module_factory=CallableRef(this_mod, "_NOT_CALLABLE_TARGET"),
                ),
            )
        )

    with pytest.raises(TypeError, match="expected ApiModuleSpec"):
        resolve_api_modules(
            (
                ModuleManifest(
                    name="alpha",
                    api_module_factory=CallableRef(this_mod, "_bad_return_factory"),
                ),
            )
        )

    with pytest.raises(ValueError, match="mismatched name"):
        resolve_api_modules(
            (
                ModuleManifest(
                    name="beta",
                    api_module_factory=CallableRef(this_mod, "_sample_api_factory"),
                ),
            )
        )

    with pytest.raises(ValueError, match="non-empty"):
        ApiModuleSpec(name="   ")


@pytest.mark.unit
def test_resolve_worker_modules_validates_factory_contract() -> None:
    this_mod = __name__
    ok_manifest = ModuleManifest(
        name="alpha",
        worker_module_factory=CallableRef(this_mod, "_sample_worker_factory"),
    )
    resolved = resolve_worker_modules((ModuleManifest(name="api_only"), ok_manifest))
    assert len(resolved) == 1
    assert resolved[0].name == "alpha"

    with pytest.raises(RuntimeError, match="Failed to load worker module factory"):
        resolve_worker_modules(
            (ModuleManifest(name="alpha", worker_module_factory=CallableRef("no.such.mod", "fn")),)
        )

    with pytest.raises(RuntimeError, match="not callable"):
        resolve_worker_modules(
            (
                ModuleManifest(
                    name="alpha",
                    worker_module_factory=CallableRef(this_mod, "_NOT_CALLABLE_TARGET"),
                ),
            )
        )

    with pytest.raises(TypeError, match="expected WorkerModuleSpec"):
        resolve_worker_modules(
            (
                ModuleManifest(
                    name="alpha",
                    worker_module_factory=CallableRef(this_mod, "_bad_return_factory"),
                ),
            )
        )

    with pytest.raises(ValueError, match="mismatched name"):
        resolve_worker_modules(
            (
                ModuleManifest(
                    name="beta",
                    worker_module_factory=CallableRef(this_mod, "_sample_worker_factory"),
                ),
            )
        )

    with pytest.raises(ValueError, match="non-empty"):
        WorkerModuleSpec(
            name="  ",
            build_bundle=lambda _ctx: WorkerModuleBundle(module_name="x"),
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_worker_module_bundle_lifo_close_egress_discovery() -> None:
    closed: list[str] = []

    async def _c1() -> None:
        closed.append("first")

    async def _c2() -> None:
        closed.append("second")

    async def _discover(_repo: ConnectionRepositoryPort) -> tuple[str, ...]:
        return ("itron",)

    empty_bundle = WorkerModuleBundle(module_name="empty")
    assert (
        await empty_bundle.discover_egress_slugs(cast("ConnectionRepositoryPort", object())) == ()
    )

    bundle = WorkerModuleBundle(
        module_name="alpha",
        discover_egress_slugs_fn=_discover,
        closers=(("first", _c1), ("second", _c2)),
    )
    assert await bundle.discover_egress_slugs(cast("ConnectionRepositoryPort", object())) == (
        "itron",
    )
    await bundle.aclose()
    assert closed == ["second", "first"]
    _ = RuntimeContext
