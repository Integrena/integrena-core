"""Unified local ASGI simulator server mounting all 10 isolated utility components + Control Plane.

Run locally via ``pnpm dev`` (or ``pnpm --filter @integrena/sims dev``, default ``http://127.0.0.1:9100``).
Strictly non-production tooling; never imported by production runtime modules.
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI
from fastapi.responses import JSONResponse

from config import RuntimeSettings
from simulators.common.operating_mode import HealthProfile, LoadProfile
from simulators.common.ports import (
    ExtractionTriggerPort,
    OutageBusPublisherPort,
    WebhookTransportPort,
)
from simulators.common.world import (
    DEFAULT_LOCAL_SIMULATOR_SCALE,
    DEFAULT_LOCAL_SIMULATOR_SEED,
    FleetScale,
)
from simulators.control import (
    ComponentSimulatorRegistry,
    HttpxWebhookTransportAdapter,
    PubSubOutageBusPublisherAdapter,
    SimulatorEmitterSupervisor,
    build_default_utility_suite,
    build_kafka_outage_bus_publisher,
    create_control_plane_app,
)
from storage.adapters import ObstoreObjectStorage
from storage.ports import ObjectStoragePort

logger = structlog.get_logger(__name__)


def _resolve_local_bronze_storage() -> ObjectStoragePort | None:
    """Wire ObstoreObjectStorage from RuntimeSettings when local object-store env is configured."""
    if not os.environ.get("INTEGRENA_OBJECT_STORE_ENDPOINT"):
        return None
    try:
        settings = RuntimeSettings.from_env()
        return ObstoreObjectStorage.from_cell_config(
            scheme=settings.object_store_scheme.value,
            endpoint=settings.object_store_endpoint,
            bucket=settings.object_store_bucket,
            access_key=settings.object_store_access_key,
            secret_key=settings.object_store_secret_key,
            allow_http=settings.object_store_allow_http,
            region=settings.object_store_region,
        )
    except ValueError as exc:
        logger.warning(
            "simulator_local_bronze_storage_skipped",
            reason=str(exc),
        )
        return None


def _resolve_local_outage_publisher() -> PubSubOutageBusPublisherAdapter | None:
    """Wire Kafka-backed OutageBusPublisherPort when INTEGRENA_KAFKA_BOOTSTRAP_SERVERS is set."""
    if not os.environ.get("INTEGRENA_KAFKA_BOOTSTRAP_SERVERS"):
        return None
    try:
        settings = RuntimeSettings.from_env()
        return build_kafka_outage_bus_publisher(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            client_id="integrena-simulators",
        )
    except ValueError as exc:
        logger.warning(
            "simulator_local_kafka_publisher_skipped",
            reason=str(exc),
        )
        return None


def _is_auto_emit_enabled(explicit: bool | None) -> bool:
    if explicit is not None:
        return explicit
    return os.environ.get("SIM_AUTO_EMIT", "").strip().lower() in ("1", "true", "yes")


def create_local_simulators_app(
    *,
    scale: FleetScale = DEFAULT_LOCAL_SIMULATOR_SCALE,
    seed: int = DEFAULT_LOCAL_SIMULATOR_SEED,
    bronze_storage: ObjectStoragePort | None = None,
    claim_storage: ObjectStoragePort | None = None,
    outage_publisher: OutageBusPublisherPort | None = None,
    webhook_transport: WebhookTransportPort | None = None,
    extraction_trigger: ExtractionTriggerPort | None = None,
    require_cis_auth: bool = False,
    initial_load: LoadProfile = LoadProfile.NORMAL,
    initial_health: HealthProfile = HealthProfile.HEALTHY,
    auto_emit: bool | None = None,
) -> FastAPI:
    """Build and mount all 10 isolated utility app simulators plus the /sim Control Plane."""
    resolved_bronze = (
        bronze_storage if bronze_storage is not None else _resolve_local_bronze_storage()
    )
    owned_kafka_adapter: PubSubOutageBusPublisherAdapter | None = None
    resolved_outage_pub = outage_publisher
    if resolved_outage_pub is None:
        owned_kafka_adapter = _resolve_local_outage_publisher()
        resolved_outage_pub = owned_kafka_adapter

    owned_httpx_transport: HttpxWebhookTransportAdapter | None = None
    resolved_webhooks: WebhookTransportPort
    if webhook_transport is not None:
        resolved_webhooks = webhook_transport
    else:
        owned_httpx_transport = HttpxWebhookTransportAdapter()
        resolved_webhooks = owned_httpx_transport

    registry: ComponentSimulatorRegistry = build_default_utility_suite(
        scale=scale,
        seed=seed,
        bronze_storage=resolved_bronze,
        claim_storage=claim_storage or resolved_bronze,
        outage_publisher=resolved_outage_pub,
        webhook_transport=resolved_webhooks,
        extraction_trigger=extraction_trigger,
        require_cis_auth=require_cis_auth,
        initial_load=initial_load,
        initial_health=initial_health,
    )
    supervisor = SimulatorEmitterSupervisor(registry)
    run_supervisor = _is_auto_emit_enabled(auto_emit)

    @asynccontextmanager
    async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
        try:
            if owned_kafka_adapter is not None:
                await owned_kafka_adapter.start()
            if run_supervisor:
                await supervisor.start()
            yield
        finally:
            if supervisor.is_running:
                await supervisor.stop()
            if owned_kafka_adapter is not None:
                await owned_kafka_adapter.close()
            if owned_httpx_transport is not None:
                await owned_httpx_transport.aclose()

    app = FastAPI(
        title="Integrena Local Utility Component Simulators",
        version="2.0.0",
        lifespan=_lifespan,
    )
    app.state.simulator_registry = registry
    app.state.simulator_supervisor = supervisor

    @app.get("/health")
    async def health() -> JSONResponse:
        return JSONResponse(
            {
                "status": "ok",
                "simulators": list(registry.component_ids()),
                "mounts": {
                    entry.component.component_id: entry.component.mount_path
                    for entry in registry.entries()
                },
                "control_plane": "/sim",
            }
        )

    for entry in registry.entries():
        app.mount(entry.component.mount_path, entry.app)

    app.mount("/sim", create_control_plane_app(registry))
    return app
