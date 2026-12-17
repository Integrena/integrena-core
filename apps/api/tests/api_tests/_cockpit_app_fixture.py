"""Full Operations Cockpit FastAPI TestClient fixture builder."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from fastapi.testclient import TestClient

from api import (
    ApiRuntime,
    LiveExtractionProgressDto,
    PipelineStageStatusDto,
    PipelineWithLiveMetricsDto,
    create_app,
)
from api.adapters import ParquetQuarantineQueryAdapter, RepositoryConnectionHealthAdapter
from config import CellSettings
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    ConnectionStatus,
    PipelineEdge,
    PipelineGraphSpec,
    PipelineStageNode,
)
from energy_api_plugin import (
    EnergyDeliveryWorkflowIdResolver,
    EnergyWorkflowRunPresentationResolver,
)
from energy_canonical import ConnectionCategory
from http_api import ApiPluginRuntimeExtensions
from seedwork import DomainError, Result

from ._cockpit_fixture_helpers import (
    build_cockpit_sample_data,
    make_quarantine_parquet_bytes,
    write_self_signed_cert,
)
from ._fakes import (
    FakeObjectStorage,
    FakePipelineCatalog,
    FakeReplayCoordinator,
    FakeTemporalOps,
    InMemoryOpsStore,
    OidcTestHarness,
)

type CockpitEnv = tuple[
    TestClient,
    OidcTestHarness,
    InMemoryOpsStore,
    FakeTemporalOps,
    FakeReplayCoordinator,
]


class StaticConnectionRepo(ConnectionRepositoryPort):
    def __init__(self, items: tuple[ConnectionSpec, ...]) -> None:
        self._items = items

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return self._items

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return next((c for c in self._items if c.id == connection_id), None)

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return next((c for c in self._items if c.slug == slug), None)

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        return Result.ok(spec)

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        _ = connection_id
        return Result.ok(True)

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        _ = connection_id
        return ()

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        return ()

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        _ = entity_id
        return None

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        return Result.ok(entity)

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        _ = (entity_id, checkpoint_cursor, records_synced_delta, synced_at_utc)
        raise NotImplementedError

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        _ = entity_id
        return Result.ok(True)


def _conn_spec(
    now: datetime,
    cid: str,
    name: str,
    vendor: str,
    protocol: ConnectionProtocol,
    url: str,
    cert_name: str,
) -> ConnectionSpec:
    return ConnectionSpec(
        id=cid,
        slug=cid,
        name=name,
        category=ConnectionCategory.HES,
        vendor=vendor,
        protocol=protocol,
        endpoint_url=url,
        auth_type=ConnectionAuthType.MTLS,
        mtls_cert_path=cert_name,
        status=ConnectionStatus.ACTIVE,
        created_at_utc=now,
        updated_at_utc=now,
    )


def build_full_cockpit_app(tmp_path: Path) -> CockpitEnv:
    now = datetime.now(UTC)
    sample = build_cockpit_sample_data(now)

    healthy_cert = tmp_path / "healthy.pem"
    warning_cert = tmp_path / "warning.pem"
    critical_cert = tmp_path / "critical.pem"
    expired_cert = tmp_path / "expired.pem"
    future_cert = tmp_path / "future.pem"
    write_self_signed_cert(healthy_cert, days_until_expiry=90, cn="landis.utility.local")
    write_self_signed_cert(warning_cert, days_until_expiry=15, cn="itron.utility.local")
    write_self_signed_cert(critical_cert, days_until_expiry=3, cn="sap.utility.local")
    write_self_signed_cert(expired_cert, days_until_expiry=-2, cn="legacy.utility.local")
    write_self_signed_cert(
        future_cert, days_until_expiry=90, days_before_valid=5, cn="future.utility.local"
    )

    storage = FakeObjectStorage(
        {
            sample.batch.bronze_uri: sample.bronze_raw,
            sample.gz_batch.bronze_uri: sample.gz_raw,
            "quarantine/landis/b1.parquet": make_quarantine_parquet_bytes(),
        }
    )
    ops_store = InMemoryOpsStore(
        batches=(sample.batch, sample.gz_batch),
        jobs=(sample.job,),
        slices=(sample.slc, sample.slc_delivered),
        deliveries=(sample.delivery, sample.delivered_entry),
        meter_events=(sample.meter_event,),
        meters=(sample.meter,),
        traces=(sample.trace_item,),
    )
    temporal_ops = FakeTemporalOps(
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
    replay_coord = FakeReplayCoordinator()
    pipeline_catalog = FakePipelineCatalog(
        (
            PipelineWithLiveMetricsDto(
                spec=PipelineGraphSpec(
                    pipeline_id="energy.mdm_hes_extract",
                    name="MDM Multi-HES Extract",
                    stages=(
                        PipelineStageNode("bronze", "Bronze Ingress", "INGEST"),
                        PipelineStageNode("silver", "Silver Iceberg", "TRANSFORM"),
                    ),
                    edges=(PipelineEdge("bronze", "silver"),),
                ),
                stage_metrics=(PipelineStageStatusDto("bronze", processed_24h=100, failed_24h=2),),
            ),
        )
    )
    live_states = {"sap-isu": "OPEN"}

    conn_health = RepositoryConnectionHealthAdapter(
        connection_repo=StaticConnectionRepo(
            (
                _conn_spec(
                    now,
                    "lg-east",
                    "Landis+Gyr East",
                    "landis_gyr",
                    ConnectionProtocol.REST,
                    "https://lg.local/api",
                    healthy_cert.name,
                ),
                _conn_spec(
                    now,
                    "itron-west",
                    "Itron West",
                    "itron",
                    ConnectionProtocol.SOAP,
                    "https://itron.local/soap",
                    warning_cert.name,
                ),
                _conn_spec(
                    now,
                    "sap-isu",
                    "SAP IS-U",
                    "sap_isu",
                    ConnectionProtocol.REST,
                    "https://sap.local/odata",
                    critical_cert.name,
                ),
                _conn_spec(
                    now,
                    "legacy-oms",
                    "Legacy OMS",
                    "oms",
                    ConnectionProtocol.REST,
                    "https://oms.local",
                    expired_cert.name,
                ),
                _conn_spec(
                    now,
                    "future-cert",
                    "Future Cert",
                    "sensus",
                    ConnectionProtocol.REST,
                    "https://future.local",
                    future_cert.name,
                ),
                _conn_spec(
                    now,
                    "missing-cert",
                    "Missing Cert",
                    "sensus",
                    ConnectionProtocol.REST,
                    "https://sensus.local",
                    "nope.pem",
                ),
            )
        ),
        circuit_state_provider=lambda cid: live_states.get(cid, "CLOSED"),
        allowed_cert_root=tmp_path,
    )
    harness = OidcTestHarness()
    runtime = ApiRuntime(
        authz_runtime=harness.authz_runtime,
        ops_store=ops_store,
        object_storage=storage,
        replay_coordinator=replay_coord,
        temporal_ops=temporal_ops,
        quarantine_query=ParquetQuarantineQueryAdapter(object_storage=storage),
        pipeline_catalog=pipeline_catalog,
        connection_health=conn_health,
    )
    app = create_app(
        settings=CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=runtime,
        plugin_extensions=ApiPluginRuntimeExtensions(
            delivery_workflow_id_resolver=EnergyDeliveryWorkflowIdResolver(),
            workflow_presentation_resolver=EnergyWorkflowRunPresentationResolver(),
        ),
    )
    return (TestClient(app), harness, ops_store, temporal_ops, replay_coord)
