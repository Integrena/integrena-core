"""Replay DTOs and audit mixin(single-tenant Utility Cell)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from canonical import JsonDict
from replay.domain.enums import ReplayStage, ReplayStatus, ReplayTargetType


@dataclass(frozen=True, slots=True)
class ReplayPreviewRequestDTO:
    """Request to compute dry-run side-effects and diff boundaries of a proposed replay."""

    target_id: str
    target_stage: ReplayStage
    target_type: ReplayTargetType = ReplayTargetType.BATCH
    modified_payload: JsonDict | None = None


@dataclass(frozen=True, slots=True)
class ReplayPreviewResponseDTO:
    """Calculated dry-run side-effects and impact summary of a proposed replay."""

    target_id: str
    target_type: ReplayTargetType
    target_stage: ReplayStage
    affected_entity_count: int
    total_record_count: int
    window_start_utc: datetime
    window_end_utc: datetime
    estimated_duration_seconds: float
    will_deliver_to_egress: bool
    requires_idempotency_key: bool


@dataclass(frozen=True, slots=True)
class ExecuteReplayCommandDTO:
    """Command to execute a 4-stage surgical replay."""

    target_id: str
    target_stage: ReplayStage
    actor: str
    reason: str
    idempotency_key: str
    target_type: ReplayTargetType = ReplayTargetType.BATCH
    payload_override: JsonDict | None = None
    original_trace_id: str | None = None
    correlation_id: str | None = None


@dataclass(frozen=True, slots=True)
class ReplayExecutionResultDTO:
    """Immediate outcome of initiating a surgical replay."""

    replay_id: str
    target_id: str
    target_type: ReplayTargetType
    trace_id: str
    target_stage: ReplayStage
    status: ReplayStatus
    initiated_at_utc: datetime
    was_idempotency_hit: bool = False


@dataclass(kw_only=True)
class ReplayAuditRecord:
    """Standard audit ledger fields for idempotent replay operations."""

    id: str
    idempotency_key: str
    target_type: ReplayTargetType
    target_id: str
    target_stage: ReplayStage
    trace_id: str
    parent_trace_id: str
    actor: str
    reason: str
    payload_sha256: str
    affected_records: int
    status: ReplayStatus
    created_at: datetime
    original_trace_id: str | None = None
    correlation_id: str | None = None
    payload_override: JsonDict | None = None
    error_message: str | None = None
    completed_at: datetime | None = None
