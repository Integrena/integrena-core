"""MDM multi-HES historical extraction job and per-HES slice domain models."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime

from energy.entities.models.enums import (
    DeliveryMode,
    ExtractionJobStatus,
    ExtractionSliceStatus,
)

TERMINAL_EXTRACTION_JOB_STATUSES: frozenset[ExtractionJobStatus] = frozenset(
    {
        ExtractionJobStatus.COMPLETED,
        ExtractionJobStatus.PARTIAL_SLA,
        ExtractionJobStatus.FAILED,
    }
)

ALLOWED_EXTRACTION_SLICE_TRANSITIONS: Mapping[
    ExtractionSliceStatus, frozenset[ExtractionSliceStatus]
] = {
    ExtractionSliceStatus.PENDING: frozenset(
        {
            ExtractionSliceStatus.DISPATCHED,
            ExtractionSliceStatus.RECEIVED,
            ExtractionSliceStatus.DELIVERED,
            ExtractionSliceStatus.FAILED,
        }
    ),
    ExtractionSliceStatus.DISPATCHED: frozenset(
        {
            ExtractionSliceStatus.DISPATCHED,
            ExtractionSliceStatus.RECEIVED,
            ExtractionSliceStatus.DELIVERED,
            ExtractionSliceStatus.FAILED,
        }
    ),
    ExtractionSliceStatus.RECEIVED: frozenset(
        {
            ExtractionSliceStatus.RECEIVED,
            ExtractionSliceStatus.DELIVERED,
            ExtractionSliceStatus.FAILED,
        }
    ),
    ExtractionSliceStatus.FAILED: frozenset(
        {
            ExtractionSliceStatus.DISPATCHED,
            ExtractionSliceStatus.RECEIVED,
            ExtractionSliceStatus.DELIVERED,
            ExtractionSliceStatus.FAILED,
        }
    ),
    ExtractionSliceStatus.DELIVERED: frozenset(),
}


@dataclass(frozen=True)
class MdmExtractCommand:
    """Inbound command from MDM requesting a multi-HES historical meter read extract."""

    correlation_id: str
    requested_by_system: str
    range_start_utc: datetime
    range_end_utc: datetime
    delivery_mode: DeliveryMode
    meter_serials: tuple[str, ...]


@dataclass(frozen=True)
class ExtractionJob:
    """Parent scatter-gather extraction job tracking all per-HES slices."""

    id: str
    correlation_id: str
    temporal_workflow_id: str
    requested_by_system: str
    range_start_utc: datetime
    range_end_utc: datetime
    delivery_mode: DeliveryMode
    total_slices: int
    completed_slices: int
    failed_slices: int
    status: ExtractionJobStatus
    created_at_utc: datetime
    completed_at_utc: datetime | None = None


@dataclass(frozen=True)
class ExtractionSlice:
    """One vendor/endpoint/time-window slice fanned out from an ExtractionJob."""

    id: str
    job_id: str
    hes_vendor: str
    hes_endpoint_key: str
    slice_start_utc: datetime
    slice_end_utc: datetime
    meter_count: int
    status: ExtractionSliceStatus
    batch_manifest_id: str | None = None
    last_error_code: str | None = None
    last_error_detail: str | None = None
    dispatched_at_utc: datetime | None = None
    completed_at_utc: datetime | None = None
