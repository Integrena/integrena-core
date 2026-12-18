"""Typed in-memory Temporal, replay dispatcher, and replay sample fakes for Energy API tests."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus, DeliveryTransport
from energy.api.ports import EnergyTemporalOpsPort, LiveExtractionProgressDto
from energy.entities.models import (
    BatchManifest,
    BatchStatus,
    DeliveryMode,
    DeliverySourceRefType,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
)
from http_api import ReplayWorkflowDispatcherPort, TemporalWorkflowQueryPort
from replay import ReplayAuditRecord, ReplayLedgerRepositoryPort, ReplayStatus
from seedwork import DomainError, JsonDict, JsonValue, Result, TransientError


class FakeEnergyTemporalOps(EnergyTemporalOpsPort):
    """Typed in-memory EnergyTemporalOpsPort fake."""

    def __init__(
        self,
        progress_by_wf: dict[str, LiveExtractionProgressDto] | None = None,
        *,
        fail_progress_query: bool = False,
    ) -> None:
        self._progress = dict(progress_by_wf or {})
        self.fail_progress_query = fail_progress_query
        self.progress_queries: list[str] = []
        self.slice_replays: list[tuple[str, str, str]] = []
        self.quarantine_reprocesses: list[tuple[str, str]] = []

    async def query_extraction_progress(
        self, workflow_id: str
    ) -> Result[LiveExtractionProgressDto | None, DomainError]:
        self.progress_queries.append(workflow_id)
        if self.fail_progress_query:
            return Result.fail(
                TransientError(code="TEMPORAL_UNAVAILABLE", message="Temporal server unreachable")
            )
        return Result.ok(self._progress.get(workflow_id))

    async def trigger_slice_replay(
        self,
        *,
        job_id: str,
        slice_id: str,
        correlation_id: str,
        actor_subject: str,
        reason: str,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        _ = (correlation_id, actor_subject, payload_override)
        self.slice_replays.append((job_id, slice_id, reason))
        return Result.ok(f"wf-slice-replay-{slice_id}")

    async def trigger_quarantine_reprocess(
        self,
        *,
        batch_id: str,
        quarantine_uri: str,
        actor_subject: str,
        reason: str,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        _ = (actor_subject, reason, payload_override)
        self.quarantine_reprocesses.append((batch_id, quarantine_uri))
        return Result.ok(f"wf-quarantine-reprocess-{batch_id}")


class FakeWorkflowQueryPort(TemporalWorkflowQueryPort):
    """Typed in-memory Layer-1 TemporalWorkflowQueryPort fake."""

    def __init__(
        self,
        responses: dict[str, Result[JsonValue | None, DomainError]] | None = None,
    ) -> None:
        self.responses = dict(responses or {})
        self.queries: list[tuple[str, str]] = []

    async def query_workflow(
        self, *, workflow_id: str, query_name: str
    ) -> Result[JsonValue | None, DomainError]:
        self.queries.append((workflow_id, query_name))
        return self.responses.get(workflow_id, Result.ok(None))


@dataclass(frozen=True)
class DispatchedStageReplay:
    """Recorded call to ReplayWorkflowDispatcherPort.trigger_stage_replay."""

    replay_kind: str
    target_id: str
    correlation_id: str
    actor_subject: str
    reason: str
    artifact_uri: str | None
    trace_id: str | None
    payload_override: JsonDict | None


class FakeReplayDispatcherPort(ReplayWorkflowDispatcherPort):
    """Typed in-memory Layer-1 ReplayWorkflowDispatcherPort fake."""

    def __init__(self, *, fail_error: DomainError | None = None) -> None:
        self.fail_error = fail_error
        self.dispatched: list[DispatchedStageReplay] = []

    async def trigger_stage_replay(
        self,
        *,
        replay_kind: str,
        target_id: str,
        correlation_id: str,
        actor_subject: str,
        reason: str,
        artifact_uri: str | None = None,
        trace_id: str | None = None,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        if self.fail_error is not None:
            return Result.fail(self.fail_error)
        self.dispatched.append(
            DispatchedStageReplay(
                replay_kind=replay_kind,
                target_id=target_id,
                correlation_id=correlation_id,
                actor_subject=actor_subject,
                reason=reason,
                artifact_uri=artifact_uri,
                trace_id=trace_id,
                payload_override=payload_override,
            )
        )
        return Result.ok(f"replay:{replay_kind.lower()}:{target_id}:{len(self.dispatched)}")


class InMemoryReplayLedger(ReplayLedgerRepositoryPort):
    """Typed in-memory ReplayLedgerRepositoryPort fake."""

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
        self, replay_id: str, *, status: ReplayStatus, error_message: str | None = None
    ) -> None:
        rec = self.by_id[replay_id]
        rec.status = status
        rec.error_message = error_message


def sample_replay_records() -> tuple[
    BatchManifest,
    ExtractionJob,
    ExtractionSlice,
    ExtractionSlice,
    DeliveryLedgerEntry,
    DeliveryLedgerEntry,
]:
    """Build deterministic records for 4-stage Energy StageReplayProcessor tests."""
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
