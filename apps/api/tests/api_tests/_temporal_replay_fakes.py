"""In-memory Temporal, replay ledger, and connection fakes for adapter unit tests."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import cast

from temporalio.client import Client

from api.adapters import TemporalOpsAdapter
from connections import (
    ConnectionEntityConfig,
    ConnectionRepositoryPort,
    ConnectionSpec,
)
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
    DeliveryTransport,
)
from energy_canonical import (
    BatchManifest,
    BatchStatus,
    DeliveryMode,
    DeliverySourceRefType,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
)
from replay import (
    ReplayAuditRecord,
    ReplayLedgerRepositoryPort,
    ReplayStatus,
)
from seedwork import DomainError, Result
from temporal import TemporalConnectionConfig


class InMemoryReplayLedger(ReplayLedgerRepositoryPort):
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
class StubWorkflowHandle:
    workflow_id: str
    query_result: object = None
    query_exc: BaseException | None = None

    async def query(self, query_name: str) -> object:
        _ = query_name
        if self.query_exc is not None:
            raise self.query_exc
        return self.query_result


class StubTemporalClient:
    def __init__(self) -> None:
        self.handles: dict[str, StubWorkflowHandle] = {}
        self.started: list[tuple[str, object, str, str]] = []
        self.start_exc: BaseException | None = None

    def get_workflow_handle(self, workflow_id: str) -> StubWorkflowHandle:
        return self.handles.get(workflow_id, StubWorkflowHandle(workflow_id=workflow_id))

    async def start_workflow(
        self,
        workflow: str,
        arg: object,
        *,
        id: str,
        task_queue: str,
    ) -> StubWorkflowHandle:
        if self.start_exc is not None:
            raise self.start_exc
        self.started.append((workflow, arg, id, task_queue))
        return StubWorkflowHandle(workflow_id=id)


def sample_replay_records() -> tuple[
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


def adapter_with_stub(client: StubTemporalClient) -> TemporalOpsAdapter:
    async def _connect(_cfg: TemporalConnectionConfig) -> Client:
        return cast("Client", client)

    return TemporalOpsAdapter(
        connection_config=TemporalConnectionConfig(target_host="localhost:7233"),
        replay_workflow_name="energy.ReplayWorkflow",
        connection_entity_sync_workflow_name="energy.ConnectionEntitySyncWorkflow",
        client_connector=_connect,
    )


class StubSingleConnectionRepo(ConnectionRepositoryPort):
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
