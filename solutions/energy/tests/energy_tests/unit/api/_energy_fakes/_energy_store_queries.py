"""In-memory EnergyOpsStorePort mixin for health metrics, batches, extractions, and events."""

from __future__ import annotations

from datetime import datetime

from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus
from energy.entities.models import (
    BatchManifest,
    BatchStatus,
    Consumer,
    DeviceCommand,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    GridTopology,
    MeterAsset,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
    MeterHesBinding,
    OpsHealthMetricsSnapshot,
    Premise,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)
from http_api import OpsPage


class _EnergyStoreQueriesMixin:
    batches: dict[str, BatchManifest]
    jobs: dict[str, ExtractionJob]
    slices: dict[str, ExtractionSlice]
    deliveries: dict[str, DeliveryLedgerEntry]
    meter_events: dict[str, MeterEvent]
    consumers: dict[str, Consumer]
    premises: dict[str, Premise]
    service_points: dict[str, ServicePoint]
    meters: dict[str, MeterAsset]
    hes_bindings: dict[str, MeterHesBinding]
    grid_topology: dict[str, GridTopology]
    service_orders: dict[str, ServiceOrder]
    work_orders: dict[str, WorkOrder]
    device_commands: dict[str, DeviceCommand]

    async def get_24h_health_metrics(self, *, since_utc: datetime) -> OpsHealthMetricsSnapshot:
        recent_batches = [b for b in self.batches.values() if b.received_at_utc >= since_utc]
        return OpsHealthMetricsSnapshot(
            raw_rows_24h=sum(b.raw_row_count for b in recent_batches),
            valid_rows_24h=sum(b.valid_row_count for b in recent_batches),
            quarantined_rows_24h=sum(b.quarantined_row_count for b in recent_batches),
            duplicate_rows_24h=sum(b.duplicate_row_count for b in recent_batches),
            active_extraction_jobs=sum(
                1 for j in self.jobs.values() if j.status is ExtractionJobStatus.RUNNING
            ),
            open_meter_events=sum(
                1
                for ev in self.meter_events.values()
                if ev.status in (MeterEventStatus.OPEN, MeterEventStatus.ESCALATING)
            ),
            escalated_meter_events=sum(
                1 for ev in self.meter_events.values() if ev.status is MeterEventStatus.ESCALATED
            ),
            failed_deliveries_24h=sum(
                1
                for d in self.deliveries.values()
                if d.status is DeliveryStatus.FAILED and d.created_at_utc >= since_utc
            ),
            open_outage_events=sum(
                1
                for ev in self.meter_events.values()
                if ev.event_category is MeterEventCategory.OUTAGE
                and ev.status in (MeterEventStatus.OPEN, MeterEventStatus.ESCALATING)
            ),
            escalated_outage_events_24h=sum(
                1
                for ev in self.meter_events.values()
                if ev.event_category is MeterEventCategory.OUTAGE
                and ev.escalated_at_utc is not None
                and ev.escalated_at_utc >= since_utc
            ),
            outage_events_24h=sum(
                1
                for ev in self.meter_events.values()
                if ev.event_category is MeterEventCategory.OUTAGE
                and ev.detected_at_utc >= since_utc
            ),
        )

    async def list_batches(
        self,
        *,
        status: BatchStatus | str | None = None,
        hes_vendor: str | None = None,
        correlation_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[BatchManifest]:
        items = list(self.batches.values())
        if status is not None:
            st = status.value if isinstance(status, BatchStatus) else status.strip().upper()
            items = [b for b in items if b.status.value == st]
        if hes_vendor:
            items = [b for b in items if b.hes_vendor.lower() == hes_vendor.strip().lower()]
        if correlation_id:
            items = [b for b in items if b.correlation_id == correlation_id.strip()]
        if from_utc is not None:
            items = [b for b in items if b.received_at_utc >= from_utc]
        if to_utc is not None:
            items = [b for b in items if b.received_at_utc <= to_utc]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def get_batch_by_id(self, batch_id: str) -> BatchManifest | None:
        return self.batches.get(batch_id)

    async def sum_silver_interval_rows(self) -> int:
        return sum(b.valid_row_count for b in self.batches.values() if b.silver_uri is not None)

    async def get_entity_catalog_counts(self) -> dict[str, int]:
        return {
            "consumers": len(self.consumers),
            "premises": len(self.premises),
            "service_points": len(self.service_points),
            "meter_assets": len(self.meters),
            "meter_hes_bindings": len(self.hes_bindings),
            "grid_topology": len(self.grid_topology),
            "service_orders": len(self.service_orders),
            "work_orders": len(self.work_orders),
            "meter_events": len(self.meter_events),
            "device_commands": len(self.device_commands),
            "interval_readings": await self.sum_silver_interval_rows(),
        }

    async def list_silver_batches(
        self,
        *,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 500,
        offset: int = 0,
    ) -> OpsPage[BatchManifest]:
        items = [b for b in self.batches.values() if b.silver_uri is not None]
        if hes_vendor and hes_vendor.strip():
            items = [b for b in items if b.hes_vendor.lower() == hes_vendor.strip().lower()]
        if batch_id and batch_id.strip():
            items = [b for b in items if b.id == batch_id.strip()]
        if source_connection_id and source_connection_id.strip():
            items = [b for b in items if b.source_connection_id == source_connection_id.strip()]
        items.sort(key=lambda b: b.received_at_utc, reverse=True)
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_extraction_jobs(
        self,
        *,
        status: ExtractionJobStatus | str | None = None,
        requested_by_system: str | None = None,
        hes_vendor: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ExtractionJob]:
        items = list(self.jobs.values())
        if status is not None:
            st = status.value if isinstance(status, ExtractionJobStatus) else status.strip().upper()
            items = [j for j in items if j.status.value == st]
        if requested_by_system:
            items = [
                j
                for j in items
                if j.requested_by_system.lower() == requested_by_system.strip().lower()
            ]
        if hes_vendor:
            target_v = hes_vendor.strip().lower()
            matching_job_ids = {
                s.job_id for s in self.slices.values() if s.hes_vendor.lower() == target_v
            }
            items = [j for j in items if j.id in matching_job_ids]
        if from_utc is not None:
            items = [j for j in items if j.created_at_utc >= from_utc]
        if to_utc is not None:
            items = [j for j in items if j.created_at_utc <= to_utc]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def get_extraction_job_by_id(self, job_id: str) -> ExtractionJob | None:
        return self.jobs.get(job_id)

    async def get_extraction_job_with_slices(
        self, job_id: str
    ) -> tuple[ExtractionJob, tuple[ExtractionSlice, ...]] | None:
        job = self.jobs.get(job_id)
        if job is None:
            return None
        slices = tuple(s for s in self.slices.values() if s.job_id == job_id)
        return (job, slices)

    async def get_extraction_slice_by_id(self, slice_id: str) -> ExtractionSlice | None:
        return self.slices.get(slice_id)

    async def list_meter_events(
        self,
        *,
        query: str | None = None,
        event_category: MeterEventCategory | str | None = None,
        severity: MeterEventSeverity | str | None = None,
        status: MeterEventStatus | str | None = None,
        hes_vendor: str | None = None,
        feeder_id: str | None = None,
        transformer_id: str | None = None,
        meter_serial: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[MeterEvent]:
        items = list(self.meter_events.values())
        if query and query.strip():
            q = query.strip().lower()
            items = [
                ev
                for ev in items
                if q in ev.id.lower()
                or q in ev.external_event_id.lower()
                or q in ev.meter_serial.lower()
                or q in ev.event_category.value.lower()
                or q in (ev.event_type_code or "").lower()
                or q in ev.severity.value.lower()
                or q in ev.status.value.lower()
                or q in (ev.feeder_id or "").lower()
                or q in (ev.transformer_id or "").lower()
                or q in (ev.service_point_id or "").lower()
                or q in ev.hes_vendor.lower()
            ]
        if event_category is not None:
            cat = (
                event_category.value
                if isinstance(event_category, MeterEventCategory)
                else event_category.strip().upper()
            )
            if cat:
                items = [ev for ev in items if ev.event_category.value == cat]
        if severity is not None:
            sev = (
                severity.value
                if isinstance(severity, MeterEventSeverity)
                else severity.strip().upper()
            )
            if sev:
                items = [ev for ev in items if ev.severity.value == sev]
        if status is not None:
            st = status.value if isinstance(status, MeterEventStatus) else status.strip().upper()
            if st:
                items = [ev for ev in items if ev.status.value == st]
        if hes_vendor and hes_vendor.strip():
            hv = hes_vendor.strip().lower()
            items = [ev for ev in items if ev.hes_vendor.lower() == hv]
        if feeder_id and feeder_id.strip():
            items = [ev for ev in items if ev.feeder_id == feeder_id.strip()]
        if transformer_id and transformer_id.strip():
            items = [ev for ev in items if ev.transformer_id == transformer_id.strip()]
        if meter_serial and meter_serial.strip():
            items = [ev for ev in items if ev.meter_serial == meter_serial.strip()]
        if from_utc is not None:
            items = [ev for ev in items if ev.detected_at_utc >= from_utc]
        if to_utc is not None:
            items = [ev for ev in items if ev.detected_at_utc <= to_utc]
        items.sort(key=lambda ev: (ev.detected_at_utc, ev.id), reverse=True)
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))
