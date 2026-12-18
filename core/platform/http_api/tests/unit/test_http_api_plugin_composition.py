"""Unit tests for ApiHttpPlugin router mounting and fail-closed extension composition."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

import pytest
from fastapi import APIRouter, FastAPI
from fastapi.testclient import TestClient

from authz import CapabilityDescriptor, RoleDefinitionDTO
from connections import ConnectorCatalogItemDto, PipelineGraphSpec, PipelineStageNode
from http_api import (
    ApiHttpPlugin,
    ApiPluginRuntimeContext,
    ApiPluginRuntimeExtensions,
    PipelineStageStatusDto,
    compose_api_plugin_extensions,
    mount_plugin_routers,
)
from plugins.api import ApiSolutionPlugin
from policies import PolicyTypeDescriptor
from replay import (
    ReplayPreviewResponseDTO,
    ReplayStage,
)
from seedwork import DomainError, JsonDict, Result
from temporal.contracts import WorkflowCatalogEntryDto


class _StubReplayProcessor:
    def __init__(self, stage: ReplayStage) -> None:
        self.stage = stage

    async def preview_replay(
        self,
        target_id: str,
        modified_payload: JsonDict | None = None,
    ) -> Result[ReplayPreviewResponseDTO, DomainError]:
        _ = (target_id, modified_payload)
        raise NotImplementedError

    async def replay_stage(
        self,
        target_id: str,
        new_trace_id: str,
        parent_trace_id: str,
        *,
        actor: str,
        reason: str,
        modified_payload: JsonDict | None = None,
    ) -> Result[bool, DomainError]:
        _ = (target_id, new_trace_id, parent_trace_id, actor, reason, modified_payload)
        raise NotImplementedError


class _StubMetricsProvider:
    def __init__(self, pipeline_id: str) -> None:
        self._pipeline_id = pipeline_id

    async def compute_stage_metrics(
        self,
        specs: Sequence[PipelineGraphSpec],
        *,
        since_utc: datetime,
    ) -> Mapping[str, tuple[PipelineStageStatusDto, ...]]:
        _ = (specs, since_utc)
        return {self._pipeline_id: (PipelineStageStatusDto(stage_id="in", processed_24h=7),)}


class _StubHttpPlugin(ApiSolutionPlugin, ApiHttpPlugin):
    def __init__(
        self,
        plugin_name: str,
        route_path: str,
        *,
        include_in_schema: bool = True,
        duplicate_route: bool = False,
    ) -> None:
        self._name = plugin_name
        self._route_path = route_path
        self._include_in_schema = include_in_schema
        self._duplicate_route = duplicate_route

    @property
    def name(self) -> str:
        return self._name

    def display_title(self) -> str | None:
        return None

    def connector_catalog(self) -> tuple[ConnectorCatalogItemDto, ...]:
        return ()

    def allowed_connection_categories(self) -> frozenset[str]:
        return frozenset()

    def supported_canonical_entity_types(self) -> frozenset[str]:
        return frozenset()

    def non_pii_delivery_source_ref_types(self) -> frozenset[str]:
        return frozenset()

    def workflow_catalog(self) -> tuple[WorkflowCatalogEntryDto, ...]:
        return ()

    def webhook_command_workflows(self) -> frozenset[str]:
        return frozenset()

    def pipeline_specs(self) -> tuple[PipelineGraphSpec, ...]:
        return ()

    def policy_type_descriptors(self) -> tuple[PolicyTypeDescriptor, ...]:
        return ()

    def capability_descriptors(self) -> tuple[CapabilityDescriptor, ...]:
        return ()

    def role_definitions(self) -> tuple[RoleDefinitionDTO, ...]:
        return ()

    def default_replay_workflow_name(self) -> str | None:
        return None

    def default_connection_sync_workflow_name(self) -> str | None:
        return None

    def build_http_routers(self) -> tuple[APIRouter, ...]:
        router = APIRouter()

        @router.get(self._route_path, include_in_schema=self._include_in_schema)
        async def _endpoint() -> dict[str, str]:
            return {"plugin": self._name}

        if self._duplicate_route:

            @router.get(self._route_path, include_in_schema=self._include_in_schema)
            async def _duplicate() -> dict[str, str]:
                return {"plugin": self._name}

        return (router,)

    def build_runtime_extensions(self, ctx: ApiPluginRuntimeContext) -> ApiPluginRuntimeExtensions:
        _ = ctx
        return ApiPluginRuntimeExtensions()


@pytest.mark.unit
def test_compose_extensions_fails_closed_on_duplicate_replay_stage() -> None:
    ext_a = ApiPluginRuntimeExtensions(
        replay_processors=(_StubReplayProcessor(ReplayStage.STAGE_3_SILVER_EGRESS),)
    )
    ext_b = ApiPluginRuntimeExtensions(
        replay_processors=(_StubReplayProcessor(ReplayStage.STAGE_3_SILVER_EGRESS),)
    )
    with pytest.raises(ValueError, match="Duplicate replay processor"):
        compose_api_plugin_extensions([("alpha", ext_a), ("beta", ext_b)])


@pytest.mark.unit
def test_compose_extensions_fails_closed_on_duplicate_plugin_state_key() -> None:
    ext_a = ApiPluginRuntimeExtensions(plugin_state={"shared": object()})
    ext_b = ApiPluginRuntimeExtensions(plugin_state={"SHARED": object()})
    with pytest.raises(ValueError, match="Duplicate plugin_state key 'shared'"):
        compose_api_plugin_extensions([("alpha", ext_a), ("beta", ext_b)])


@pytest.mark.unit
async def test_composite_pipeline_metrics_provider_rejects_duplicate_pipeline_id() -> None:
    composed = compose_api_plugin_extensions(
        [
            (
                "alpha",
                ApiPluginRuntimeExtensions(pipeline_metrics_provider=_StubMetricsProvider("p1")),
            ),
            (
                "beta",
                ApiPluginRuntimeExtensions(pipeline_metrics_provider=_StubMetricsProvider("p1")),
            ),
        ]
    )
    assert composed.pipeline_metrics_provider is not None
    spec = PipelineGraphSpec(
        pipeline_id="p1",
        name="P1",
        stages=(PipelineStageNode(stage_id="in", label="In", kind="INGEST"),),
    )
    with pytest.raises(ValueError, match="emitted metrics for pipeline_id 'p1'"):
        await composed.pipeline_metrics_provider.compute_stage_metrics(
            (spec,), since_utc=datetime.now(UTC)
        )


@pytest.mark.unit
def test_mount_plugin_routers_mounts_non_conflicting_routes() -> None:
    app = FastAPI()
    plugin = _StubHttpPlugin("alpha", "/api/v1/alpha/ping")
    mount_plugin_routers(app, (plugin,))
    resp = TestClient(app).get("/api/v1/alpha/ping")
    assert resp.status_code == 200
    assert resp.json() == {"plugin": "alpha"}


@pytest.mark.unit
def test_compose_extensions_rejects_duplicate_plugin_name() -> None:
    with pytest.raises(ValueError, match="Duplicate ApiHttpPlugin runtime extensions"):
        compose_api_plugin_extensions(
            [("alpha", ApiPluginRuntimeExtensions()), ("ALPHA", ApiPluginRuntimeExtensions())]
        )


@pytest.mark.unit
def test_mount_plugin_routers_fails_closed_on_hidden_route_collision() -> None:
    app = FastAPI()

    @app.get("/healthz", include_in_schema=False)
    async def _health() -> dict[str, str]:
        return {"status": "ok"}

    plugin = _StubHttpPlugin("alpha", "/healthz", include_in_schema=False)
    with pytest.raises(ValueError, match="conflicting HTTP routes"):
        mount_plugin_routers(app, (plugin,))


@pytest.mark.unit
def test_mount_plugin_routers_fails_closed_on_renamed_path_param_collision() -> None:
    app = FastAPI()
    core_router = APIRouter(prefix="/api/v1")

    @core_router.get("/items/{id}")
    async def _core_item(id: str) -> dict[str, str]:
        return {"id": id}

    app.include_router(core_router)
    plugin = _StubHttpPlugin("alpha", "/api/v1/items/{item_id}")
    with pytest.raises(ValueError, match="conflicting HTTP routes"):
        mount_plugin_routers(app, (plugin,))


@pytest.mark.unit
def test_mount_plugin_routers_fails_closed_on_intra_router_duplicate() -> None:
    app = FastAPI()
    plugin = _StubHttpPlugin("alpha", "/api/v1/dup", duplicate_route=True)
    with pytest.raises(ValueError, match="conflicting HTTP routes"):
        mount_plugin_routers(app, (plugin,))
