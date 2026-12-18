"""Flow 1 contracts: MDM Multi-HES Historical Interval Extract DTOs (Claim-Check safe)."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum

from energy.entities.models import (
    DeliveryMode,
    ExtractionJobStatus,
)

MAX_INLINE_METER_SERIALS = 5_000
MAX_INLINE_METER_SERIALS_BYTES = 1_000_000


class CorrelationTier(StrEnum):
    """3-Tier async Bronze drop correlation strategy (with explicit ambiguity/orphan outcomes)."""

    EXPLICIT_CORRELATION_ID = "EXPLICIT_CORRELATION_ID"
    OPEN_SLICE_WINDOW_MATCH = "OPEN_SLICE_WINDOW_MATCH"
    UNSOLICITED_SCHEDULED_DROP = "UNSOLICITED_SCHEDULED_DROP"
    AMBIGUOUS_SLICE_MATCH = "AMBIGUOUS_SLICE_MATCH"
    ORPHANED_CORRELATION = "ORPHANED_CORRELATION"


class PartialSlaPolicy(StrEnum):
    """Explicit policy for CONSOLIDATED mode when SLA timeout expires with partial slices ready."""

    DELIVER_PARTIAL = "DELIVER_PARTIAL"
    FAIL_ON_PARTIAL = "FAIL_ON_PARTIAL"


@dataclass(frozen=True)
class MdmExtractWorkflowInput:
    """Input to MdmHesExtractWorkflow (Claim-Check-safe: >5K meters use meter_serials_uri)."""

    correlation_id: str
    requested_by_system: str
    range_start_iso: str
    range_end_iso: str
    meter_serials: list[str] = field(default_factory=list)
    meter_serials_uri: str | None = None
    delivery_mode: str = DeliveryMode.STREAMING.value
    partial_sla_policy: str = PartialSlaPolicy.DELIVER_PARTIAL.value
    sla_timeout_seconds: int = 14_400
    slice_window_hours: int = 24
    callback_url: str | None = None

    def __post_init__(self) -> None:
        if not self.correlation_id.strip():
            raise ValueError("correlation_id must be non-empty")
        if not self.requested_by_system.strip():
            raise ValueError("requested_by_system must be non-empty")
        try:
            DeliveryMode(self.delivery_mode)
        except ValueError as exc:
            raise ValueError(
                f"delivery_mode must be one of {[m.value for m in DeliveryMode]} "
                f"(got '{self.delivery_mode}')"
            ) from exc
        try:
            PartialSlaPolicy(self.partial_sla_policy)
        except ValueError as exc:
            raise ValueError(
                f"partial_sla_policy must be one of {[p.value for p in PartialSlaPolicy]} "
                f"(got '{self.partial_sla_policy}')"
            ) from exc
        if isinstance(self.sla_timeout_seconds, bool) or self.sla_timeout_seconds < 1:
            raise ValueError("sla_timeout_seconds must be an int >= 1")
        if isinstance(self.slice_window_hours, bool) or self.slice_window_hours < 1:
            raise ValueError("slice_window_hours must be an int >= 1")
        if len(self.meter_serials) > MAX_INLINE_METER_SERIALS:
            raise ValueError(
                f"Inline meter_serials ({len(self.meter_serials)}) exceeds Claim-Check cap "
                f"({MAX_INLINE_METER_SERIALS}); pass meter_serials_uri instead."
            )
        inline_bytes = sum(len(s.encode("utf-8")) for s in self.meter_serials)
        if inline_bytes > MAX_INLINE_METER_SERIALS_BYTES:
            raise ValueError(
                f"Inline meter_serials UTF-8 byte size ({inline_bytes} bytes) exceeds Claim-Check cap "
                f"({MAX_INLINE_METER_SERIALS_BYTES} bytes); pass meter_serials_uri instead."
            )
        if not self.meter_serials and not (
            self.meter_serials_uri and self.meter_serials_uri.strip()
        ):
            raise ValueError("Either meter_serials or meter_serials_uri must be provided")


@dataclass(frozen=True)
class PlannedSliceDto:
    """One vendor/endpoint/time-window slice referencing its meter list via Object Storage URI."""

    slice_id: str
    job_id: str
    hes_vendor: str
    hes_endpoint_key: str
    slice_start_iso: str
    slice_end_iso: str
    meter_serials_uri: str
    meter_count: int


@dataclass(frozen=True)
class VendorSliceGroupDto:
    """All slices belonging to one HES vendor (spawned as one isolated Child Workflow)."""

    hes_vendor: str
    slices: list[PlannedSliceDto]


@dataclass(frozen=True)
class MultiHesSlicePlanDto:
    """Output of resolve_and_plan_hes_slices activity (lightweight URI-referenced plan)."""

    job_id: str
    correlation_id: str
    vendor_groups: list[VendorSliceGroupDto]
    unmapped_meter_count: int = 0
    unmapped_meter_serials_uri: str | None = None


@dataclass(frozen=True)
class HesVendorExtractInput:
    """Input to HesVendorExtractChildWorkflow (1 child per HES vendor)."""

    parent_workflow_id: str
    job_id: str
    correlation_id: str
    requested_by_system: str
    hes_vendor: str
    slices: list[PlannedSliceDto]
    delivery_mode: str = DeliveryMode.STREAMING.value
    sla_timeout_seconds: int = 14_400
    callback_url: str | None = None

    def __post_init__(self) -> None:
        if not self.requested_by_system.strip():
            raise ValueError("requested_by_system must be non-empty")


@dataclass(frozen=True)
class DispatchSliceRequestDto:
    """Activity input for dispatching one extraction slice on a per-HES rate-limited queue."""

    correlation_id: str
    slice: PlannedSliceDto
    callback_url: str | None = None


@dataclass(frozen=True)
class DispatchSliceResultDto:
    """Activity output after dispatching an extraction slice to a vendor HES."""

    slice_id: str
    hes_vendor: str
    external_request_id: str
    delivery_ledger_id: str


@dataclass(frozen=True)
class SliceBatchReadySignal:
    """Signal sent to HesVendorExtractChildWorkflow when Silver batch is normalized."""

    slice_id: str
    batch_id: str
    silver_uri: str
    record_count: int
    payload_sha256: str
    hes_vendor: str


@dataclass(frozen=True)
class SliceFailedSignal:
    """Signal sent to HesVendorExtractChildWorkflow when an async HES drop fails."""

    slice_id: str
    error_code: str
    error_detail: str


@dataclass(frozen=True)
class SliceDeliverRequestDto:
    """Activity input to deliver a normalized Silver batch to downstream MDM."""

    correlation_id: str
    requested_by_system: str
    slice_id: str
    batch_id: str
    silver_uri: str
    record_count: int
    payload_sha256: str
    hes_vendor: str

    def __post_init__(self) -> None:
        if not self.requested_by_system.strip():
            raise ValueError("requested_by_system must be non-empty")


@dataclass(frozen=True)
class ConsolidatedDeliverRequestDto:
    """Activity input delivering all ready multi-HES Silver batches in CONSOLIDATED mode."""

    correlation_id: str
    requested_by_system: str
    job_id: str
    batches: list[SliceBatchReadySignal]

    def __post_init__(self) -> None:
        if not self.requested_by_system.strip():
            raise ValueError("requested_by_system must be non-empty")


@dataclass(frozen=True)
class SliceDeliverResultDto:
    """Activity output confirming idempotent MDM delivery."""

    slice_id: str
    batch_id: str
    delivery_ledger_id: str
    external_ack_id: str | None
    delivered: bool


@dataclass(frozen=True)
class HesVendorProgressDto:
    """Live progress snapshot reported by one HesVendorExtractChildWorkflow."""

    hes_vendor: str
    total_slices: int
    dispatched_slices: int
    completed_slices: int
    failed_slices: int
    timed_out_slices: int


@dataclass(frozen=True)
class HesVendorExtractResultDto:
    """Final result returned by HesVendorExtractChildWorkflow to MdmHesExtractWorkflow."""

    hes_vendor: str
    total_slices: int
    completed_slices: int
    failed_slices: int
    timed_out_slices: int
    delivered_batch_ids: list[str] = field(default_factory=list)
    ready_batches: list[SliceBatchReadySignal] = field(default_factory=list)
    failed_slice_ids: list[str] = field(default_factory=list)
    timed_out_slice_ids: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class ExtractJobProgressDto:
    """Live aggregate progress returned by MdmHesExtractWorkflow.@workflow.query."""

    correlation_id: str
    total_slices: int
    dispatched_slices: int
    completed_slices: int
    failed_slices: int
    timed_out_slices: int
    vendors: dict[str, HesVendorProgressDto] = field(default_factory=dict)


@dataclass(frozen=True)
class FinalizeExtractJobRequestDto:
    """Activity input persisting terminal ExtractionJob counters, status, and failed slices."""

    job_id: str
    correlation_id: str
    total_slices: int
    completed_slices: int
    failed_slices: int
    timed_out_slices: int
    failed_slice_ids: list[str] = field(default_factory=list)
    timed_out_slice_ids: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class ExtractJobSummaryDto:
    """Final output of MdmHesExtractWorkflow."""

    job_id: str
    correlation_id: str
    status: str
    total_slices: int
    completed_slices: int
    failed_slices: int
    timed_out_slices: int
    unmapped_meter_count: int
    vendor_results: list[HesVendorExtractResultDto] = field(default_factory=list)


@dataclass(frozen=True)
class BatchCorrelationResolution:
    """Result of the 3-tier async Bronze drop correlation resolver."""

    tier: CorrelationTier
    slice_id: str | None = None
    job_id: str | None = None
    child_workflow_id: str | None = None
    candidate_slice_ids: tuple[str, ...] = ()


def resolve_extraction_job_status(
    *,
    total_slices: int,
    completed_slices: int,
    failed_slices: int,
    timed_out_slices: int,
) -> ExtractionJobStatus:
    """Single source of truth computing terminal ExtractionJobStatus from slice counts."""
    if total_slices == 0 or (failed_slices == 0 and timed_out_slices == 0):
        return ExtractionJobStatus.COMPLETED
    if completed_slices > 0:
        return ExtractionJobStatus.PARTIAL_SLA
    return ExtractionJobStatus.FAILED
