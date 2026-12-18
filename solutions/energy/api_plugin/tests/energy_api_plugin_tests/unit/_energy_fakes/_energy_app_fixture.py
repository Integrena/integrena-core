"""Lightweight FastAPI test app mounting EnergyApiPlugin routers (zero apps/api imports)."""

from __future__ import annotations

from datetime import UTC, datetime

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from sqlalchemy.exc import SQLAlchemyError

from config import RuntimeSettings
from connections import ConnectionRepositoryPort
from database import DatabaseError
from energy_ami import SilverReadingsQueryPort
from energy_api_plugin import (
    ENERGY_STATE_KEY,
    EnergyApiPlugin,
    EnergyApiState,
    EnergyDeliveryWorkflowIdResolver,
    EnergyOpsStorePort,
    EnergyTemporalOpsPort,
    EnergyWorkflowRunPresentationResolver,
    LiveExtractionProgressDto,
    ParquetQuarantineQueryAdapter,
    QuarantineQueryPort,
)
from energy_canonical import DeviceCommandRepositoryPort, DisconnectPolicyRepositoryPort
from http_api import (
    ApiHostServices,
    ApiPluginRuntimeExtensions,
    AuthzRuntimePort,
    IngressTemporalDispatcherPort,
    PlatformOpsStorePort,
)
from plugins.api import compose_api_plugin_bundle
from storage import ObjectStoragePort

from ._cockpit_fixture_helpers import build_cockpit_sample_data, make_quarantine_parquet_bytes
from ._energy_adapters import (
    InMemoryDeviceCommandRepo,
    InMemoryDisconnectPolicyRepo,
    StubIngressDispatcher,
)
from ._energy_store import InMemoryEnergyOpsStore
from ._energy_temporal_fakes import FakeEnergyTemporalOps
from ._oidc_harness import OidcTestHarness
from ._platform_fakes import FakeObjectStorage, InMemoryPlatformOpsStore

type EnergyCockpitEnv = tuple[
    TestClient,
    OidcTestHarness,
    InMemoryEnergyOpsStore,
    InMemoryPlatformOpsStore,
    FakeEnergyTemporalOps,
]


def _register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(SQLAlchemyError)
    async def _handle_sqlalchemy_error(request: Request, exc: SQLAlchemyError) -> JSONResponse:
        _ = (request, exc)
        return JSONResponse(
            status_code=503,
            content={
                "detail": {
                    "code": "OPS_STORE_UNAVAILABLE",
                    "message": "Operational PostgreSQL database is temporarily unavailable.",
                    "remediation_hint": "Verify PostgreSQL connectivity and connection pool health.",
                }
            },
        )

    @app.exception_handler(DatabaseError)
    async def _handle_database_error(request: Request, exc: DatabaseError) -> JSONResponse:
        _ = (request, exc)
        return JSONResponse(
            status_code=503,
            content={
                "detail": {
                    "code": "OPS_STORE_UNAVAILABLE",
                    "message": "Operational PostgreSQL database encountered an error.",
                    "remediation_hint": "Verify PostgreSQL connectivity and query health.",
                }
            },
        )

    @app.exception_handler(TimeoutError)
    async def _handle_timeout_error(request: Request, exc: TimeoutError) -> JSONResponse:
        _ = (request, exc)
        return JSONResponse(
            status_code=503,
            content={
                "detail": {
                    "code": "UPSTREAM_TIMEOUT",
                    "message": "Operational backend timed out while serving the request.",
                    "remediation_hint": "Retry the request or inspect backend latency.",
                }
            },
        )


def build_energy_test_app(
    *,
    authz_runtime: AuthzRuntimePort | None,
    energy_ops_store: EnergyOpsStorePort | None = None,
    platform_ops_store: PlatformOpsStorePort | None = None,
    object_storage: ObjectStoragePort | None = None,
    quarantine_query: QuarantineQueryPort | None = None,
    silver_query: SilverReadingsQueryPort | None = None,
    temporal_ops: EnergyTemporalOpsPort | None = None,
    ingress_dispatcher: IngressTemporalDispatcherPort | None = None,
    connection_repo: ConnectionRepositoryPort | None = None,
    disconnect_policy_repo: DisconnectPolicyRepositoryPort | None = None,
    device_command_repo: DeviceCommandRepositoryPort | None = None,
    settings: RuntimeSettings | None = None,
) -> FastAPI:
    """Mount EnergyApiPlugin routers onto a standalone FastAPI instance."""
    plugin = EnergyApiPlugin()
    state = EnergyApiState(
        ops_store=energy_ops_store,
        object_storage=object_storage,
        quarantine_query=quarantine_query,
        silver_query=silver_query,
        temporal_ops=temporal_ops,
        ingress_dispatcher=ingress_dispatcher,
        connection_repo=connection_repo,
        disconnect_policy_repo=disconnect_policy_repo,
        device_command_repo=device_command_repo,
    )
    app = FastAPI(title=plugin.display_title() or "Energy API Plugin Test", version="0.1.0")
    app.state.settings = settings or RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    app.state.api_host = ApiHostServices(
        authz_runtime=authz_runtime,
        platform_ops_store=platform_ops_store,
        plugin_bundle=compose_api_plugin_bundle((plugin,)),
        plugin_extensions=ApiPluginRuntimeExtensions(
            delivery_workflow_id_resolver=EnergyDeliveryWorkflowIdResolver(),
            workflow_presentation_resolver=EnergyWorkflowRunPresentationResolver(),
            plugin_state={ENERGY_STATE_KEY: state},
        ),
    )
    _register_exception_handlers(app)
    for router in plugin.build_http_routers():
        app.include_router(router)
    return app


def build_energy_cockpit_app() -> EnergyCockpitEnv:
    """Build a seeded standalone Energy Operations Cockpit TestClient environment."""
    now = datetime.now(UTC)
    sample = build_cockpit_sample_data(now)
    storage = FakeObjectStorage(
        {
            sample.batch.bronze_uri: sample.bronze_raw,
            sample.gz_batch.bronze_uri: sample.gz_raw,
            "quarantine/landis/b1.parquet": make_quarantine_parquet_bytes(),
        }
    )
    energy_store = InMemoryEnergyOpsStore(
        batches=(sample.batch, sample.gz_batch),
        jobs=(sample.job,),
        slices=(sample.slc, sample.slc_delivered),
        deliveries=(sample.delivery, sample.delivered_entry),
        meter_events=(sample.meter_event,),
        meters=(sample.meter,),
        traces=(sample.trace_item,),
    )
    platform_store = InMemoryPlatformOpsStore(
        deliveries=(sample.delivery, sample.delivered_entry),
    )
    temporal_ops = FakeEnergyTemporalOps(
        {
            sample.job.temporal_workflow_id: LiveExtractionProgressDto(
                correlation_id=sample.job.correlation_id,
                total_slices=2,
                dispatched_slices=2,
                completed_slices=1,
                failed_slices=1,
                timed_out_slices=0,
            )
        }
    )
    harness = OidcTestHarness()
    app = build_energy_test_app(
        authz_runtime=harness.authz_runtime,
        energy_ops_store=energy_store,
        platform_ops_store=platform_store,
        object_storage=storage,
        quarantine_query=ParquetQuarantineQueryAdapter(object_storage=storage),
        temporal_ops=temporal_ops,
    )
    return (TestClient(app), harness, energy_store, platform_store, temporal_ops)


def build_energy_operations_client() -> tuple[
    TestClient,
    OidcTestHarness,
    InMemoryEnergyOpsStore,
    InMemoryPlatformOpsStore,
    InMemoryDisconnectPolicyRepo,
    InMemoryDeviceCommandRepo,
    StubIngressDispatcher,
]:
    """Build a standalone Energy Operations TestClient for calendar and device command tests."""
    harness = OidcTestHarness()
    energy_store = InMemoryEnergyOpsStore()
    platform_store = InMemoryPlatformOpsStore()
    policy_repo = InMemoryDisconnectPolicyRepo()
    cmd_repo = InMemoryDeviceCommandRepo()
    dispatcher = StubIngressDispatcher()
    app = build_energy_test_app(
        authz_runtime=harness.authz_runtime,
        energy_ops_store=energy_store,
        platform_ops_store=platform_store,
        disconnect_policy_repo=policy_repo,
        device_command_repo=cmd_repo,
        ingress_dispatcher=dispatcher,
    )
    return (
        TestClient(app),
        harness,
        energy_store,
        platform_store,
        policy_repo,
        cmd_repo,
        dispatcher,
    )
