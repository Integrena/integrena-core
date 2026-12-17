"""Application use case for <2s Global Support Search, Unified Diagnosis Card, and 4-Stage Lineage."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus
from energy_api_plugin.ports import EnergyOpsStorePort
from energy_canonical import (
    BatchManifest,
    BatchStatus,
    ExtractionJob,
    ExtractionJobStatus,
    GridTopology,
    MeterAsset,
    MeterEvent,
    MeterEventStatus,
    MeterHesBinding,
    ServiceOrder,
    ServiceOrderStatus,
    ServicePoint,
    WorkOrder,
    WorkOrderStatus,
)
from seedwork import DomainError, Result, ValidationError
from strace import TraceLineageItemDTO, TraceStatus


@dataclass(frozen=True)
class GlobalLineageSearchQuery:
    """Co-located query DTO for <2s global support lineage search."""

    query: str


class DiagnosisSeverity(StrEnum):
    """Canonical severity level for the Operations Cockpit Support Diagnosis Card."""

    ERROR = "ERROR"
    WARNING = "WARNING"
    INFO = "INFO"
    HEALTHY = "HEALTHY"


@dataclass(frozen=True)
class DiagnosisCardDto:
    """Plain-English support diagnosis card summarizing root status and next operator action."""

    severity: DiagnosisSeverity
    headline: str
    remediation_hint: str


@dataclass(frozen=True)
class LineageSearchResultDto:
    """Unified 4-stage lineage search result spanning Meter, Batch, Job, Delivery, Events & Traces."""

    query: str
    diagnosis: DiagnosisCardDto
    meter_asset: MeterAsset | None = None
    service_point: ServicePoint | None = None
    hes_binding: MeterHesBinding | None = None
    grid_topology: GridTopology | None = None
    batches: tuple[BatchManifest, ...] = ()
    extraction_job: ExtractionJob | None = None
    deliveries: tuple[DeliveryLedgerEntry, ...] = ()
    meter_events: tuple[MeterEvent, ...] = ()
    service_order: ServiceOrder | None = None
    work_order: WorkOrder | None = None
    traces: tuple[TraceLineageItemDTO, ...] = ()


def _build_diagnosis(
    *,
    query: str,
    meter_asset: MeterAsset | None,
    batches: tuple[BatchManifest, ...],
    extraction_job: ExtractionJob | None,
    deliveries: tuple[DeliveryLedgerEntry, ...],
    meter_events: tuple[MeterEvent, ...],
    service_order: ServiceOrder | None,
    work_order: WorkOrder | None,
    traces: tuple[TraceLineageItemDTO, ...],
) -> DiagnosisCardDto:
    failed_deliv = next((d for d in deliveries if d.status is DeliveryStatus.FAILED), None)
    if failed_deliv is not None:
        return DiagnosisCardDto(
            severity=DiagnosisSeverity.ERROR,
            headline=(
                f"Outbound delivery '{failed_deliv.id}' to {failed_deliv.target_system} failed "
                f"({failed_deliv.error_code or 'DELIVERY_FAILED'})."
            ),
            remediation_hint=(
                "Inspect delivery_ledger error detail and trigger Stage 3 Delivery Replay after resolving downstream issue."
            ),
        )
    if extraction_job is not None and extraction_job.status in (
        ExtractionJobStatus.FAILED,
        ExtractionJobStatus.PARTIAL_SLA,
    ):
        return DiagnosisCardDto(
            severity=(
                DiagnosisSeverity.ERROR
                if extraction_job.status is ExtractionJobStatus.FAILED
                else DiagnosisSeverity.WARNING
            ),
            headline=(
                f"Extraction job '{extraction_job.id}' ended in {extraction_job.status.value} "
                f"({extraction_job.failed_slices}/{extraction_job.total_slices} slices failed)."
            ),
            remediation_hint=(
                "Inspect failed HES slices in Extraction Detail and trigger Stage 0 Slice Replay."
            ),
        )
    failed_batch = next((b for b in batches if b.status is BatchStatus.FAILED), None)
    if failed_batch is not None:
        return DiagnosisCardDto(
            severity=DiagnosisSeverity.ERROR,
            headline=f"AMI batch '{failed_batch.id}' ({failed_batch.hes_vendor}) failed processing.",
            remediation_hint="Inspect raw Bronze snippet and trigger Stage 1 Bronze Replay.",
        )
    if service_order is not None and service_order.status is ServiceOrderStatus.FAILED:
        return DiagnosisCardDto(
            severity=DiagnosisSeverity.ERROR,
            headline=f"Service order '{service_order.id}' failed execution.",
            remediation_hint="Inspect service order payload and downstream CIS/HES error logs.",
        )
    if work_order is not None and work_order.status is WorkOrderStatus.FAILED:
        return DiagnosisCardDto(
            severity=DiagnosisSeverity.ERROR,
            headline=f"Work order '{work_order.id}' failed execution.",
            remediation_hint="Inspect work order payload and field management system acknowledgment.",
        )
    failed_trace = next((t for t in traces if t.status is TraceStatus.FAILED), None)
    if failed_trace is not None:
        return DiagnosisCardDto(
            severity=DiagnosisSeverity.ERROR,
            headline=f"Pipeline trace '{failed_trace.trace_id}' failed at layer {failed_trace.primary_layer}.",
            remediation_hint="Inspect trace lineage steps and trigger surgical replay from the failing stage.",
        )
    quarantined_batch = next((b for b in batches if b.quarantined_row_count > 0), None)
    if quarantined_batch is not None:
        return DiagnosisCardDto(
            severity=DiagnosisSeverity.WARNING,
            headline=(
                f"Batch '{quarantined_batch.id}' has {quarantined_batch.quarantined_row_count} "
                "quarantined interval rows pending operator remediation."
            ),
            remediation_hint=(
                "Open Quarantine Workbench for this batch, fix root cause, and trigger Quarantine Reprocess."
            ),
        )
    active_meter_events = [ev for ev in meter_events if ev.status is not MeterEventStatus.RESOLVED]
    if active_meter_events:
        return DiagnosisCardDto(
            severity=DiagnosisSeverity.WARNING,
            headline=(
                f"Found {len(active_meter_events)} active meter event lifecycle record(s) "
                f"matching '{query}'."
            ),
            remediation_hint="Inspect meter event escalation status and downstream delivery acknowledgments.",
        )
    has_any = any(
        (
            meter_asset is not None,
            bool(batches),
            extraction_job is not None,
            bool(deliveries),
            bool(meter_events),
            service_order is not None,
            work_order is not None,
            bool(traces),
        )
    )
    if not has_any:
        return DiagnosisCardDto(
            severity=DiagnosisSeverity.INFO,
            headline=f"No lineage artifacts matched '{query}'.",
            remediation_hint=(
                "Search by exact meter_serial, meter_event_id (ig_mev_*), external_event_id, "
                "batch_id, correlation_id, work_order_id, service_point_id, or external_ack_id."
            ),
        )
    return DiagnosisCardDto(
        severity=DiagnosisSeverity.HEALTHY,
        headline=f"All matched pipeline stages for '{query}' are healthy.",
        remediation_hint="No operator intervention required.",
    )


class GlobalLineageSearchUseCase:
    """Executes single-session indexed lookups across PG16 tables for <2s support investigation."""

    def __init__(self, *, ops_store: EnergyOpsStorePort) -> None:
        self._ops_store = ops_store

    async def execute(
        self, query: GlobalLineageSearchQuery
    ) -> Result[LineageSearchResultDto, DomainError]:
        clean = query.query.strip()
        if not clean:
            return Result.fail(
                ValidationError(
                    code="VALIDATION_ERROR",
                    message="Search query parameter 'q' must be non-empty.",
                    remediation_hint="Provide a meter_serial, batch_id, correlation_id, order_id, or ack_id.",
                )
            )

        snapshot = await self._ops_store.search_lineage_snapshot(clean)
        diagnosis = _build_diagnosis(
            query=clean,
            meter_asset=snapshot.meter_asset,
            batches=snapshot.batches,
            extraction_job=snapshot.extraction_job,
            deliveries=snapshot.deliveries,
            meter_events=snapshot.meter_events,
            service_order=snapshot.service_order,
            work_order=snapshot.work_order,
            traces=snapshot.traces,
        )
        return Result.ok(
            LineageSearchResultDto(
                query=clean,
                diagnosis=diagnosis,
                meter_asset=snapshot.meter_asset,
                service_point=snapshot.service_point,
                hes_binding=snapshot.hes_binding,
                grid_topology=snapshot.grid_topology,
                batches=snapshot.batches,
                extraction_job=snapshot.extraction_job,
                deliveries=snapshot.deliveries,
                meter_events=snapshot.meter_events,
                service_order=snapshot.service_order,
                work_order=snapshot.work_order,
                traces=snapshot.traces,
            )
        )
