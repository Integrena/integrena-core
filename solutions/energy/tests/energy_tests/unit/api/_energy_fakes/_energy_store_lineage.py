"""In-memory EnergyOpsStorePort mixin for <2s global lineage search snapshots."""

from __future__ import annotations

from delivery_ledger import DeliveryLedgerEntry
from energy.api.ops_matchers import delivery_contains_meter_event
from energy.api.snapshots import LineageDbSnapshot
from energy.entities.models import (
    BatchManifest,
    ExtractionJob,
    GridTopology,
    MeterAsset,
    MeterEvent,
    MeterHesBinding,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)
from strace import TraceLineageItemDTO


class _EnergyStoreLineageMixin:
    batches: dict[str, BatchManifest]
    jobs: dict[str, ExtractionJob]
    deliveries: dict[str, DeliveryLedgerEntry]
    meter_events: dict[str, MeterEvent]
    service_points: dict[str, ServicePoint]
    meters: dict[str, MeterAsset]
    hes_bindings: dict[str, MeterHesBinding]
    grid_topology: dict[str, GridTopology]
    service_orders: dict[str, ServiceOrder]
    work_orders: dict[str, WorkOrder]
    traces: list[TraceLineageItemDTO]

    async def search_lineage_snapshot(self, query: str) -> LineageDbSnapshot:
        clean = query.strip()
        meter = self.meters.get(clean)
        if meter is None:
            meter = next((m for m in self.meters.values() if m.service_point_code == clean), None)
        hes_binding = (
            self.hes_bindings.get(meter.meter_serial)
            if meter is not None
            else self.hes_bindings.get(clean)
        )
        if meter is None and hes_binding is not None:
            meter = self.meters.get(hes_binding.meter_serial)
        sp_lookup = (
            meter.service_point_code if meter is not None and meter.service_point_code else clean
        )
        service_point = self.service_points.get(sp_lookup)
        grid_topology = self.grid_topology.get(sp_lookup)
        batches_map: dict[str, BatchManifest] = {}
        if clean in self.batches:
            batches_map[clean] = self.batches[clean]
        for b in self.batches.values():
            if b.correlation_id == clean:
                batches_map[b.id] = b
        job = self.jobs.get(clean) or next(
            (j for j in self.jobs.values() if j.correlation_id == clean), None
        )
        deliveries_map: dict[str, DeliveryLedgerEntry] = {
            d.id: d
            for d in self.deliveries.values()
            if clean in {d.id, d.correlation_id, d.source_ref_id, d.external_ack_id}
        }
        meter_events = tuple(
            ev
            for ev in self.meter_events.values()
            if clean
            in {
                ev.id,
                ev.external_event_id,
                ev.meter_serial,
                ev.service_point_id,
                ev.feeder_id,
                ev.transformer_id,
                ev.escalation_group_workflow_id,
            }
            or (meter is not None and ev.meter_serial == meter.meter_serial)
        )
        if meter is None and meter_events:
            direct_ev = next(
                (ev for ev in meter_events if clean in (ev.id, ev.external_event_id)),
                None,
            )
            distinct_serials = {ev.meter_serial for ev in meter_events}
            primary_ev = (
                direct_ev
                if direct_ev is not None
                else (meter_events[0] if len(distinct_serials) == 1 else None)
            )
            if primary_ev is not None:
                meter = self.meters.get(primary_ev.meter_serial)
                if hes_binding is None:
                    hes_binding = self.hes_bindings.get(primary_ev.meter_serial)
                ev_sp = (
                    meter.service_point_code
                    if meter is not None and meter.service_point_code
                    else primary_ev.service_point_id
                )
                if ev_sp:
                    service_point = service_point or self.service_points.get(ev_sp)
                    grid_topology = grid_topology or self.grid_topology.get(ev_sp)
        for ev in meter_events:
            for d in self.deliveries.values():
                if delivery_contains_meter_event(
                    d, event_id=ev.id, external_event_id=ev.external_event_id
                ):
                    deliveries_map[d.id] = d
        so = self.service_orders.get(clean) or next(
            (
                s
                for s in self.service_orders.values()
                if clean
                in {s.external_order_id, s.service_point_id, s.meter_serial, s.correlation_id}
            ),
            None,
        )
        wo = self.work_orders.get(clean) or next(
            (
                w
                for w in self.work_orders.values()
                if clean
                in {w.external_work_order_id, w.service_point_id, w.meter_serial, w.correlation_id}
            ),
            None,
        )
        traces = tuple(t for t in self.traces if t.correlation_id == clean or t.trace_id == clean)
        return LineageDbSnapshot(
            meter_asset=meter,
            service_point=service_point,
            hes_binding=hes_binding,
            grid_topology=grid_topology,
            batches=tuple(batches_map.values()),
            extraction_job=job,
            deliveries=tuple(deliveries_map.values()),
            meter_events=meter_events,
            service_order=so,
            work_order=wo,
            traces=traces,
        )
