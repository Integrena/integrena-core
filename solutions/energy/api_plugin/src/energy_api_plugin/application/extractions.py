"""Application use cases for Extraction Jobs, Live Temporal Slice Tracker, and Slice Replay."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime

import structlog

from audit import OperatorAuditEntry
from energy_api_plugin.ports import (
    EnergyOpsStorePort,
    EnergyTemporalOpsPort,
    LiveExtractionProgressDto,
)
from energy_canonical import (
    EnergyAuditAction,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
)
from http_api import OpsPage, PlatformOpsStorePort
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
)

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class ListExtractionJobsQuery:
    """Co-located CQRS query DTO for paginated Extraction Job listing."""

    status: ExtractionJobStatus | None = None
    requested_by_system: str | None = None
    hes_vendor: str | None = None
    from_utc: datetime | None = None
    to_utc: datetime | None = None
    limit: int = 50
    offset: int = 0


class ListExtractionJobsUseCase:
    """Lists paginated MDM Extraction Jobs through EnergyOpsStorePort."""

    def __init__(self, *, ops_store: EnergyOpsStorePort) -> None:
        self._ops_store = ops_store

    async def execute(self, query: ListExtractionJobsQuery) -> OpsPage[ExtractionJob]:
        return await self._ops_store.list_extraction_jobs(
            status=query.status,
            requested_by_system=query.requested_by_system,
            hes_vendor=query.hes_vendor,
            from_utc=query.from_utc,
            to_utc=query.to_utc,
            limit=query.limit,
            offset=query.offset,
        )


@dataclass(frozen=True)
class GetExtractionDetailQuery:
    """Co-located query DTO for fetching extraction job + slices + live Temporal progress."""

    job_id: str


@dataclass(frozen=True)
class ExtractionJobDetailDto:
    """ExtractionJob combined with PostgreSQL slice rows and live Temporal @workflow.query."""

    job: ExtractionJob
    slices: tuple[ExtractionSlice, ...]
    live_progress: LiveExtractionProgressDto | None = None


@dataclass(frozen=True)
class ReplaySliceCommand:
    """Co-located CQRS command for audited Stage 0 single-slice HES replay."""

    job_id: str
    slice_id: str
    actor_subject: str
    reason: str
    audit_metadata: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class ReplaySliceResultDto:
    """Outcome of triggering an audited single-slice HES replay."""

    job_id: str
    slice_id: str
    replay_workflow_id: str
    audit_log_id: str


class GetExtractionDetailUseCase:
    """Loads extraction job + slices in one snapshot and degrades gracefully if Temporal is down."""

    def __init__(
        self,
        *,
        ops_store: EnergyOpsStorePort,
        temporal_ops: EnergyTemporalOpsPort | None = None,
    ) -> None:
        self._ops_store = ops_store
        self._temporal_ops = temporal_ops

    async def execute(
        self, query: GetExtractionDetailQuery
    ) -> Result[ExtractionJobDetailDto, DomainError]:
        loaded = await self._ops_store.get_extraction_job_with_slices(query.job_id)
        if loaded is None:
            return Result.fail(
                NotFoundError(
                    code="EXTRACTION_JOB_NOT_FOUND",
                    message=f"Extraction job '{query.job_id}' was not found.",
                    remediation_hint="Verify the extraction job ID from GET /api/v1/extractions.",
                )
            )
        job, slices = loaded
        live_progress: LiveExtractionProgressDto | None = None
        if self._temporal_ops is not None and job.status is ExtractionJobStatus.RUNNING:
            progress_res = await self._temporal_ops.query_extraction_progress(
                job.temporal_workflow_id
            )
            if progress_res.is_ok:
                live_progress = progress_res.unwrap()
            else:
                logger.warning(
                    "temporal_progress_query_degraded",
                    job_id=job.id,
                    workflow_id=job.temporal_workflow_id,
                    error_code=progress_res.unwrap_err().code,
                )
        return Result.ok(
            ExtractionJobDetailDto(
                job=job,
                slices=slices,
                live_progress=live_progress,
            )
        )


class ReplayExtractionSliceUseCase:
    """Audited Stage 0 Replay re-dispatching a single failed/incomplete HES extraction slice."""

    def __init__(
        self,
        *,
        ops_store: EnergyOpsStorePort,
        platform_ops_store: PlatformOpsStorePort,
        temporal_ops: EnergyTemporalOpsPort | None,
    ) -> None:
        self._ops_store = ops_store
        self._platform_ops_store = platform_ops_store
        self._temporal_ops = temporal_ops

    async def execute(self, cmd: ReplaySliceCommand) -> Result[ReplaySliceResultDto, DomainError]:
        if not cmd.reason.strip():
            return Result.fail(
                ValidationError(
                    code="VALIDATION_ERROR",
                    message="A non-empty audit reason is required to replay an extraction slice.",
                    remediation_hint="Provide an incident ticket or operator reason in the request body.",
                )
            )
        if self._temporal_ops is None:
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal operations adapter is not configured.",
                    remediation_hint="Configure EnergyTemporalOpsPort to trigger replays.",
                )
            )
        job = await self._ops_store.get_extraction_job_by_id(cmd.job_id)
        if job is None:
            return Result.fail(
                NotFoundError(
                    code="EXTRACTION_JOB_NOT_FOUND",
                    message=f"Extraction job '{cmd.job_id}' was not found.",
                    remediation_hint="Verify job_id before replaying a slice.",
                )
            )
        slc = await self._ops_store.get_extraction_slice_by_id(cmd.slice_id)
        if slc is None or slc.job_id != job.id:
            return Result.fail(
                NotFoundError(
                    code="EXTRACTION_SLICE_NOT_FOUND",
                    message=f"Slice '{cmd.slice_id}' does not belong to job '{job.id}'.",
                    remediation_hint="Verify slice_id from GET /api/v1/extractions/{job_id}.",
                )
            )
        if slc.status is ExtractionSliceStatus.DELIVERED:
            return Result.fail(
                ConflictError(
                    code="SLICE_ALREADY_DELIVERED",
                    message=f"Slice '{slc.id}' is already DELIVERED and cannot be replayed via Stage 0.",
                    remediation_hint="Use Stage 3 Surgical Replay if downstream re-delivery is needed.",
                )
            )

        meta = dict(cmd.audit_metadata)
        meta["job_id"] = job.id
        meta["hes_vendor"] = slc.hes_vendor
        meta["slice_status"] = slc.status.value
        audit_entry = OperatorAuditEntry.create(
            actor_subject=cmd.actor_subject,
            action=EnergyAuditAction.EXTRACTION_SLICE_REPLAY.value,
            resource_type="extraction_slice",
            resource_id=slc.id,
            reason=cmd.reason.strip(),
            metadata=meta,
        )
        audit_res = await self._platform_ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            logger.error(
                "slice_replay_audit_persist_failed",
                job_id=job.id,
                slice_id=slc.id,
                actor_subject=cmd.actor_subject,
            )
            return Result.fail(audit_res.unwrap_err())

        trigger_res = await self._temporal_ops.trigger_slice_replay(
            job_id=job.id,
            slice_id=slc.id,
            correlation_id=job.correlation_id,
            actor_subject=cmd.actor_subject,
            reason=cmd.reason.strip(),
        )
        if trigger_res.is_err:
            err = trigger_res.unwrap_err()
            logger.error(
                "slice_replay_temporal_trigger_failed",
                job_id=job.id,
                slice_id=slc.id,
                audit_log_id=audit_entry.id,
                error_code=err.code,
            )
            return Result.fail(err)
        replay_wf_id = trigger_res.unwrap()
        logger.info(
            "slice_replay_triggered",
            job_id=job.id,
            slice_id=slc.id,
            replay_workflow_id=replay_wf_id,
            audit_log_id=audit_entry.id,
            actor_subject=cmd.actor_subject,
        )

        return Result.ok(
            ReplaySliceResultDto(
                job_id=job.id,
                slice_id=slc.id,
                replay_workflow_id=replay_wf_id,
                audit_log_id=audit_entry.id,
            )
        )
