"""SRP unit tests for TemporalOpsAdapter, 4-stage ReplayProcessors & local Cell wiring."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import pytest
from temporalio.client import Client
from temporalio.service import RPCError, RPCStatusCode

from api.adapters import (
    BronzeReplayProcessor,
    QuarantineReplayProcessor,
    RepositoryConnectionHealthAdapter,
    SilverEgressReplayProcessor,
    SourceRefetchReplayProcessor,
    TemporalOpsAdapter,
    build_default_stage_processors,
    load_cell_authz_directory,
)
from api.ports import (
    CertExpiryStatus,
    OpsStorePort,
    ReplayWorkflowDispatcherPort,
    TemporalOpsPort,
)
from config import CellSettings
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    ConnectionStatus,
)
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
    DeliveryTransport,
)
from energy_canonical import (
    BatchManifest,
    BatchStatus,
    ConnectionCategory,
    DeliveryMode,
    DeliverySourceRefType,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
)
from replay import (
    ExecuteReplayCommandDTO,
    ReplayAuditRecord,
    ReplayLedgerRepositoryPort,
    ReplayPreviewRequestDTO,
    ReplayStage,
    ReplayStatus,
    ReplayTargetType,
    UniversalReplayCoordinator,
)
from seedwork import DomainError, Result
from temporal import TemporalConnectionConfig

from ._fakes import FakeObjectStorage, FakeTemporalOps, InMemoryOpsStore


class _InMemoryReplayLedger(ReplayLedgerRepositoryPort):
    def __init__(self) -> None:
        self.by_key: dict[str, ReplayAuditRecord] = {}
        self.by_id: dict[str, ReplayAuditRecord] = {}

    async def get_by_idempotency_key(self, idempotency_key: str) -> ReplayAuditRecord | None:
        return self.by_key.get(idempotency_key)

    async def create_record(self, record: ReplayAuditRecord) -> Result[bool, DomainError]:
        self.by_key[record.idempotency_key] = record
        self.by_id[record.id] = record
        return Result.ok(True)

    async def mark_status(
        self,
        replay_id: str,
        *,
        status: ReplayStatus,
        error_message: str | None = None,
    ) -> None:
        rec = self.by_id[replay_id]
        rec.status = status
        rec.error_message = error_message


@dataclass
class _StubWorkflowHandle:
    workflow_id: str
    query_result: object = None
    query_exc: BaseException | None = None

    async def query(self, query_name: str) -> object:
        _ = query_name
        if self.query_exc is not None:
            raise self.query_exc
        return self.query_result


class _StubTemporalClient:
    def __init__(self) -> None:
        self.handles: dict[str, _StubWorkflowHandle] = {}
        self.started: list[tuple[str, object, str, str]] = []
        self.start_exc: BaseException | None = None

    def get_workflow_handle(self, workflow_id: str) -> _StubWorkflowHandle:
        return self.handles.get(workflow_id, _StubWorkflowHandle(workflow_id=workflow_id))

    async def start_workflow(
        self,
        workflow: str,
        arg: object,
        *,
        id: str,
        task_queue: str,
    ) -> _StubWorkflowHandle:
        if self.start_exc is not None:
            raise self.start_exc
        self.started.append((workflow, arg, id, task_queue))
        return _StubWorkflowHandle(workflow_id=id)


def _sample_records() -> tuple[
    BatchManifest,
    ExtractionJob,
    ExtractionSlice,
    ExtractionSlice,
    DeliveryLedgerEntry,
    DeliveryLedgerEntry,
]:
    now = datetime.now(UTC)
    bronze_sha = hashlib.sha256(b"<xml/>").hexdigest()
    batch = BatchManifest(
        id="ig_bat_u1",
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-north",
        correlation_id="corr-u1",
        bronze_uri="bronze/lg/u1.xml",
        bronze_sha256=bronze_sha,
        bronze_bytes=6,
        silver_uri="silver/lg/u1.parquet",
        quarantine_uri="quarantine/lg/u1.parquet",
        raw_row_count=100,
        valid_row_count=95,
        quarantined_row_count=5,
        duplicate_row_count=0,
        status=BatchStatus.NORMALIZED,
        received_at_utc=now - timedelta(hours=1),
        normalized_at_utc=now - timedelta(minutes=50),
    )
    job = ExtractionJob(
        id="ig_job_u1",
        correlation_id="corr-u1",
        temporal_workflow_id="mdm-extract:corr-u1",
        requested_by_system="oracle_mdm",
        range_start_utc=now - timedelta(hours=4),
        range_end_utc=now - timedelta(hours=1),
        delivery_mode=DeliveryMode.STREAMING,
        total_slices=2,
        completed_slices=1,
        failed_slices=1,
        status=ExtractionJobStatus.PARTIAL_SLA,
        created_at_utc=now - timedelta(hours=2),
        completed_at_utc=now - timedelta(minutes=40),
    )
    failed_slice = ExtractionSlice(
        id="ig_slc_fail",
        job_id=job.id,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-north",
        slice_start_utc=now - timedelta(hours=4),
        slice_end_utc=now - timedelta(hours=2),
        meter_count=250,
        status=ExtractionSliceStatus.FAILED,
        batch_manifest_id=batch.id,
        last_error_code="TIMEOUT",
    )
    delivered_slice = ExtractionSlice(
        id="ig_slc_done",
        job_id=job.id,
        hes_vendor="itron",
        hes_endpoint_key="itron-west",
        slice_start_utc=now - timedelta(hours=2),
        slice_end_utc=now - timedelta(hours=1),
        meter_count=100,
        status=ExtractionSliceStatus.DELIVERED,
        completed_at_utc=now - timedelta(minutes=45),
    )
    failed_delivery = DeliveryLedgerEntry(
        id="ig_dlv_fail",
        idempotency_key="idem:dlv:fail",
        target_system="oracle_mdm",
        transport=DeliveryTransport.OBJECT_CLAIM_CHECK,
        source_ref_type=DeliverySourceRefType.BATCH,
        source_ref_id=batch.id,
        correlation_id="corr-u1",
        status=DeliveryStatus.FAILED,
        attempt_count=2,
        http_status_code=503,
        payload_sha256=bronze_sha,
        outbound_payload_uri="silver/lg/u1.parquet",
        record_count=95,
        created_at_utc=now - timedelta(minutes=30),
        updated_at_utc=now - timedelta(minutes=25),
    )
    delivered_delivery = DeliveryLedgerEntry(
        id="ig_dlv_done",
        idempotency_key="idem:dlv:done",
        target_system="oracle_mdm",
        transport=DeliveryTransport.OBJECT_CLAIM_CHECK,
        source_ref_type=DeliverySourceRefType.BATCH,
        source_ref_id=batch.id,
        correlation_id="corr-u1",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        http_status_code=200,
        payload_sha256=bronze_sha,
        outbound_payload_uri="silver/lg/u1.parquet",
        record_count=95,
        created_at_utc=now - timedelta(minutes=30),
        updated_at_utc=now - timedelta(minutes=20),
        delivered_at_utc=now - timedelta(minutes=20),
    )
    return (batch, job, failed_slice, delivered_slice, failed_delivery, delivered_delivery)


def _adapter_with_stub(client: _StubTemporalClient) -> TemporalOpsAdapter:
    async def _connect(_cfg: TemporalConnectionConfig) -> Client:
        return cast("Client", client)

    return TemporalOpsAdapter(
        connection_config=TemporalConnectionConfig(target_host="localhost:7233"),
        replay_workflow_name="energy.ReplayWorkflow",
        connection_entity_sync_workflow_name="energy.ConnectionEntitySyncWorkflow",
        client_connector=_connect,
    )


@pytest.mark.unit
async def test_temporal_ops_query_progress_parses_live_counters() -> None:
    stub = _StubTemporalClient()
    stub.handles["wf-active"] = _StubWorkflowHandle(
        workflow_id="wf-active",
        query_result={
            "correlation_id": "corr-99",
            "total_slices": 10,
            "dispatched_slices": 8,
            "completed_slices": 5,
            "failed_slices": 1,
            "timed_out_slices": 0,
        },
    )
    adapter = _adapter_with_stub(stub)

    res = await adapter.query_extraction_progress("wf-active")
    assert res.is_ok
    progress = res.unwrap()
    assert progress is not None
    assert progress.correlation_id == "corr-99"
    assert progress.total_slices == 10
    assert progress.completed_slices == 5

    blank_res = await adapter.query_extraction_progress("   ")
    assert blank_res.is_ok
    assert blank_res.unwrap() is None


@pytest.mark.unit
async def test_temporal_ops_query_handles_not_found_gracefully() -> None:
    stub = _StubTemporalClient()
    stub.handles["wf-missing"] = _StubWorkflowHandle(
        workflow_id="wf-missing",
        query_exc=RPCError("workflow not found", RPCStatusCode.NOT_FOUND, b""),
    )
    adapter = _adapter_with_stub(stub)

    res = await adapter.query_extraction_progress("wf-missing")
    assert res.is_ok
    assert res.unwrap() is None


@pytest.mark.unit
async def test_temporal_ops_query_returns_unavailable_on_transport_error() -> None:
    stub = _StubTemporalClient()
    stub.handles["wf-err"] = _StubWorkflowHandle(
        workflow_id="wf-err",
        query_exc=RPCError("unavailable", RPCStatusCode.UNAVAILABLE, b""),
    )
    adapter = _adapter_with_stub(stub)

    res = await adapter.query_extraction_progress("wf-err")
    assert res.is_err
    assert res.unwrap_err().code == "TEMPORAL_UNAVAILABLE"

    await adapter.aclose()


@pytest.mark.unit
async def test_temporal_ops_connect_failure_returns_unavailable() -> None:
    async def _fail_connect(_cfg: TemporalConnectionConfig) -> Client:
        raise OSError("Connection refused")

    adapter = TemporalOpsAdapter(
        connection_config=TemporalConnectionConfig(target_host="localhost:7233"),
        replay_workflow_name="energy.ReplayWorkflow",
        client_connector=_fail_connect,
    )
    res = await adapter.trigger_quarantine_reprocess(
        batch_id="ig_bat_1",
        quarantine_uri="quarantine/q.parquet",
        actor_subject="usr_admin",
        reason="Asset synced",
    )
    assert res.is_err
    assert res.unwrap_err().code == "TEMPORAL_UNAVAILABLE"


@pytest.mark.unit
@pytest.mark.parametrize("wf_name", [None, "", "   "])
async def test_temporal_ops_returns_transient_when_replay_workflow_unconfigured(
    wf_name: str | None,
) -> None:
    async def _connect(_cfg: TemporalConnectionConfig) -> Client:
        raise AssertionError(
            "Temporal client must not connect when replay workflow is unconfigured"
        )

    adapter = TemporalOpsAdapter(
        connection_config=TemporalConnectionConfig(target_host="localhost:7233"),
        replay_workflow_name=wf_name,
        client_connector=_connect,
    )
    res = await adapter.trigger_stage_replay(
        replay_kind="DELIVERY_REPLAY",
        target_id="dlv-1",
        correlation_id="corr-1",
        actor_subject="usr_admin",
        reason="Retry delivery",
    )
    assert res.is_err
    err = res.unwrap_err()
    assert err.code == "REPLAY_WORKFLOW_UNCONFIGURED"
    assert err.category.value == "TRANSIENT"


@pytest.mark.unit
@pytest.mark.parametrize("wf_name", [None, "", "   "])
async def test_temporal_ops_returns_transient_when_sync_workflow_unconfigured(
    wf_name: str | None,
) -> None:
    async def _connect(_cfg: TemporalConnectionConfig) -> Client:
        raise AssertionError("Temporal client must not connect when sync workflow is unconfigured")

    adapter = TemporalOpsAdapter(
        connection_config=TemporalConnectionConfig(target_host="localhost:7233"),
        connection_entity_sync_workflow_name=wf_name,
        client_connector=_connect,
    )
    sched_res = await adapter.upsert_sync_schedule(
        schedule_id="sched-1",
        connection_id="con-1",
        connection_entity_id="ent-1",
        schedule_interval="15m",
    )
    assert sched_res.is_err
    assert sched_res.unwrap_err().code == "CONNECTION_SYNC_WORKFLOW_UNCONFIGURED"
    assert sched_res.unwrap_err().category.value == "TRANSIENT"

    sync_res = await adapter.trigger_connection_entity_sync(
        connection_id="con-1",
        connection_entity_id="ent-1",
        trigger_type="MANUAL",
        correlation_id="corr-1",
    )
    assert sync_res.is_err
    assert sync_res.unwrap_err().code == "CONNECTION_SYNC_WORKFLOW_UNCONFIGURED"
    assert sync_res.unwrap_err().category.value == "TRANSIENT"


@pytest.mark.unit
async def test_temporal_ops_starts_replay_workflow_with_expected_payload() -> None:
    stub = _StubTemporalClient()
    adapter = _adapter_with_stub(stub)

    res = await adapter.trigger_slice_replay(
        job_id="ig_job_1",
        slice_id="ig_slc_1",
        correlation_id="corr-1",
        actor_subject="usr_admin",
        reason="Retry HES timeout",
        payload_override={"meter_serials": ["LG-1001"]},
    )
    assert res.is_ok
    assert res.unwrap().startswith("replay:slice_replay:ig_slc_1:")
    assert len(stub.started) == 1
    wf_name, arg, _wf_id, queue = stub.started[0]
    assert wf_name == "energy.ReplayWorkflow"
    assert queue == "default"
    assert isinstance(arg, dict)
    assert arg["replay_kind"] == "SLICE_REPLAY"
    assert arg["target_id"] == "ig_slc_1"
    assert arg["payload_override"] == {"meter_serials": ["LG-1001"]}


@pytest.mark.unit
async def test_temporal_ops_start_workflow_failure_returns_unavailable() -> None:
    stub = _StubTemporalClient()
    stub.start_exc = RPCError("dead", RPCStatusCode.UNAVAILABLE, b"")
    adapter = _adapter_with_stub(stub)

    res = await adapter.trigger_stage_replay(
        replay_kind="DELIVERY_REPLAY",
        target_id="ig_dlv_1",
        correlation_id="corr-1",
        actor_subject="usr_admin",
        reason="Retry delivery",
        artifact_uri="silver/lg/u1.parquet",
        trace_id="trc_1",
    )
    assert res.is_err
    assert res.unwrap_err().code == "TEMPORAL_UNAVAILABLE"


@pytest.mark.unit
async def test_stage_replay_processors_preview_across_all_four_stages() -> None:
    batch, job, failed_slice, delivered_slice, failed_delivery, delivered_delivery = (
        _sample_records()
    )
    store = InMemoryOpsStore(
        batches=(batch,),
        jobs=(job,),
        slices=(failed_slice, delivered_slice),
        deliveries=(failed_delivery, delivered_delivery),
    )
    storage = FakeObjectStorage(
        {
            "bronze/lg/u1.xml": b"<xml/>",
            "quarantine/lg/u1.parquet": b"PAR1",
            "silver/lg/u1.parquet": b"PAR1",
        }
    )
    stub = _StubTemporalClient()
    temporal = _adapter_with_stub(stub)
    ledger = _InMemoryReplayLedger()
    coordinator = UniversalReplayCoordinator(ledger)
    for processor in build_default_stage_processors(
        ops_store=cast("OpsStorePort", store),
        object_storage=storage,
        temporal_ops=cast("TemporalOpsPort", temporal),
        workflow_dispatcher=cast("ReplayWorkflowDispatcherPort", temporal),
    ):
        coordinator.register_processor(processor)

    cases = (
        (ReplayStage.STAGE_0_SOURCE_REFETCH, failed_slice.id, ReplayTargetType.SLICE, 250),
        (ReplayStage.STAGE_1_BRONZE_RAW, batch.id, ReplayTargetType.BATCH, 100),
        (ReplayStage.STAGE_2_QUARANTINE, batch.id, ReplayTargetType.BATCH, 5),
        (ReplayStage.STAGE_3_SILVER_EGRESS, failed_delivery.id, ReplayTargetType.RECORD, 95),
    )
    for stage, target_id, target_type, expected_count in cases:
        preview = await coordinator.preview(
            ReplayPreviewRequestDTO(
                target_id=target_id,
                target_stage=stage,
                target_type=target_type,
            )
        )
        assert preview.is_ok
        assert preview.unwrap().total_record_count == expected_count


@pytest.mark.unit
async def test_stage_replay_processors_execute_across_all_four_stages() -> None:
    batch, job, failed_slice, delivered_slice, failed_delivery, delivered_delivery = (
        _sample_records()
    )
    store = InMemoryOpsStore(
        batches=(batch,),
        jobs=(job,),
        slices=(failed_slice, delivered_slice),
        deliveries=(failed_delivery, delivered_delivery),
    )
    storage = FakeObjectStorage(
        {
            "bronze/lg/u1.xml": b"<xml/>",
            "quarantine/lg/u1.parquet": b"PAR1",
            "silver/lg/u1.parquet": b"PAR1",
        }
    )
    stub = _StubTemporalClient()
    temporal = _adapter_with_stub(stub)
    ledger = _InMemoryReplayLedger()
    coordinator = UniversalReplayCoordinator(ledger)
    for processor in build_default_stage_processors(
        ops_store=cast("OpsStorePort", store),
        object_storage=storage,
        temporal_ops=cast("TemporalOpsPort", temporal),
        workflow_dispatcher=cast("ReplayWorkflowDispatcherPort", temporal),
    ):
        coordinator.register_processor(processor)

    cases = (
        (ReplayStage.STAGE_0_SOURCE_REFETCH, failed_slice.id, ReplayTargetType.SLICE),
        (ReplayStage.STAGE_1_BRONZE_RAW, batch.id, ReplayTargetType.BATCH),
        (ReplayStage.STAGE_2_QUARANTINE, batch.id, ReplayTargetType.BATCH),
        (ReplayStage.STAGE_3_SILVER_EGRESS, failed_delivery.id, ReplayTargetType.RECORD),
    )
    for idx, (stage, target_id, target_type) in enumerate(cases):
        executed = await coordinator.execute(
            ExecuteReplayCommandDTO(
                target_id=target_id,
                target_stage=stage,
                target_type=target_type,
                actor="usr_admin",
                reason=f"Replay test {stage.value}",
                idempotency_key=f"idem-stage-{idx}",
            )
        )
        assert executed.is_ok
        assert executed.unwrap().status is ReplayStatus.IN_FLIGHT

    assert len(stub.started) == 4


@pytest.mark.unit
async def test_stage_replay_processors_enforce_guardrails() -> None:
    batch, job, failed_slice, delivered_slice, failed_delivery, delivered_delivery = (
        _sample_records()
    )
    store = InMemoryOpsStore(
        batches=(batch,),
        jobs=(job,),
        slices=(failed_slice, delivered_slice),
        deliveries=(failed_delivery, delivered_delivery),
    )
    storage = FakeObjectStorage({})
    fake_temporal = FakeTemporalOps()

    s0 = SourceRefetchReplayProcessor(
        ops_store=cast("OpsStorePort", store),
        object_storage=storage,
        temporal_ops=fake_temporal,
        workflow_dispatcher=None,
    )
    delivered_slice_res = await s0.preview_replay(delivered_slice.id)
    assert delivered_slice_res.is_err
    assert delivered_slice_res.unwrap_err().code == "SLICE_ALREADY_DELIVERED"

    s1 = BronzeReplayProcessor(
        ops_store=cast("OpsStorePort", store),
        object_storage=storage,
        temporal_ops=fake_temporal,
        workflow_dispatcher=None,
    )
    missing_bronze = await s1.preview_replay(batch.id)
    assert missing_bronze.is_err
    assert missing_bronze.unwrap_err().code == "BRONZE_ARTIFACT_MISSING"

    s2 = QuarantineReplayProcessor(
        ops_store=cast("OpsStorePort", store),
        object_storage=storage,
        temporal_ops=fake_temporal,
        workflow_dispatcher=None,
    )
    missing_q = await s2.preview_replay("ig_bat_missing")
    assert missing_q.is_err
    assert missing_q.unwrap_err().code == "REPLAY_TARGET_NOT_FOUND"

    s3 = SilverEgressReplayProcessor(
        ops_store=cast("OpsStorePort", store),
        object_storage=storage,
        temporal_ops=fake_temporal,
        workflow_dispatcher=None,
    )
    already_delivered = await s3.preview_replay(delivered_delivery.id)
    assert already_delivered.is_err
    assert already_delivered.unwrap_err().code == "DELIVERY_NOT_REPLAYABLE"


def _local_authz_manifest_path() -> Path:
    return Path(__file__).resolve().parents[4] / "config" / "local" / "authz-manifest.json"


@pytest.mark.unit
async def test_local_authz_manifest_loads_cleanly(tmp_path: Path) -> None:
    authz_manifest = _local_authz_manifest_path()

    settings = CellSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_AUTHZ_MANIFEST_PATH": str(authz_manifest),
            "INTEGRENA_MTLS_DIR": str(tmp_path),
        }
    )
    assert settings.authz_manifest_path == authz_manifest
    assert settings.mtls_dir == tmp_path

    directory, rules = load_cell_authz_directory(
        manifest_path=settings.authz_manifest_path,
        cell_org_unit_id=settings.cell_org_unit_id,
        utility_id=settings.utility_id,
    )
    assert rules == ()
    assert await directory.get_org_unit_ancestor_chain("opco_root")
    assert (
        await directory.get_principal_snapshot("11111111-1111-4111-8111-111111111111") is not None
    )


class _StubSingleConnectionRepo(ConnectionRepositoryPort):
    def __init__(self, spec: ConnectionSpec) -> None:
        self._spec = spec

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return (self._spec,)

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self._spec if self._spec.id == connection_id else None

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return self._spec if self._spec.slug == slug else None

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


@pytest.mark.unit
async def test_connection_health_reports_missing_cert_when_mtls_file_absent(
    tmp_path: Path,
) -> None:
    now = datetime.now(UTC)
    spec = ConnectionSpec(
        id="ig_con_cert_missing",
        slug="hes-lg",
        name="Landis+Gyr HES",
        category=ConnectionCategory.HES,
        vendor="landis_gyr",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://hes.utility.internal/api",
        auth_type=ConnectionAuthType.MTLS,
        mtls_cert_path="client.crt",
        status=ConnectionStatus.ACTIVE,
        created_at_utc=now,
        updated_at_utc=now,
    )
    adapter = RepositoryConnectionHealthAdapter(
        connection_repo=_StubSingleConnectionRepo(spec),
        allowed_cert_root=tmp_path,
    )
    health = await adapter.list_connection_health()
    assert len(health) == 1
    assert health[0].cert_status is CertExpiryStatus.ERROR


@pytest.mark.unit
async def test_connection_health_fails_closed_when_cert_root_unconfigured() -> None:
    now = datetime.now(UTC)
    spec = ConnectionSpec(
        id="ig_con_no_root",
        slug="hes-no-root",
        name="Landis+Gyr HES",
        category=ConnectionCategory.HES,
        vendor="landis_gyr",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://hes.utility.internal/api",
        auth_type=ConnectionAuthType.MTLS,
        mtls_cert_path="client.crt",
        status=ConnectionStatus.ACTIVE,
        created_at_utc=now,
        updated_at_utc=now,
    )
    adapter = RepositoryConnectionHealthAdapter(
        connection_repo=_StubSingleConnectionRepo(spec),
        allowed_cert_root=None,
    )
    health = await adapter.list_connection_health()
    assert len(health) == 1
    assert health[0].cert_status is CertExpiryStatus.ERROR
    assert health[0].reachable is False
    assert health[0].detail is not None
    assert "INTEGRENA_MTLS_DIR" in health[0].detail
