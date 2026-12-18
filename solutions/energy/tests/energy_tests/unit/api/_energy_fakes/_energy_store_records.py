"""In-memory EnergyOpsStorePort mixin for single-record Data Explorer detail snapshots."""

from __future__ import annotations

from collections.abc import Callable
from types import MappingProxyType

from audit import RawEventAudit
from delivery_ledger import DeliveryLedgerEntry
from energy.api.delivery_resolver import EnergyDeliveryWorkflowIdResolver
from energy.api.ops_matchers import delivery_contains_meter_event
from energy.api.snapshots import RecordDetailSnapshot
from energy.entities.models import (
    BatchManifest,
    Consumer,
    DeviceCommand,
    DeviceCommandBatch,
    GridTopology,
    MeterAsset,
    MeterEvent,
    MeterHesBinding,
    Premise,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)

_ENTITY_ALIASES: MappingProxyType[str, str] = MappingProxyType(
    {
        "consumer": "consumers",
        "consumers": "consumers",
        "premise": "premises",
        "premises": "premises",
        "service_point": "service_points",
        "service_points": "service_points",
        "meter_asset": "meter_assets",
        "meter_assets": "meter_assets",
        "meter_hes_binding": "meter_hes_bindings",
        "meter_hes_bindings": "meter_hes_bindings",
        "grid_topology": "grid_topology",
        "service_order": "service_orders",
        "service_orders": "service_orders",
        "work_order": "work_orders",
        "work_orders": "work_orders",
        "meter_event": "meter_events",
        "meter_events": "meter_events",
        "device_command": "device_commands",
        "device_commands": "device_commands",
    }
)


class _EnergyStoreRecordsMixin:
    batches: dict[str, BatchManifest]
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
    device_command_batches: dict[str, DeviceCommandBatch]
    raw_events: dict[str, RawEventAudit]

    def _detail_consumer(self, clean_id: str) -> RecordDetailSnapshot | None:
        consumer = next(
            (c for c in self.consumers.values() if clean_id in (c.id, c.account_number)),
            None,
        )
        if consumer is None:
            return None
        return RecordDetailSnapshot(
            entity_type="consumers", record_id=consumer.id, consumer=consumer
        )

    def _detail_premise(self, clean_id: str) -> RecordDetailSnapshot | None:
        premise = next(
            (p for p in self.premises.values() if clean_id in (p.id, p.premise_code)),
            None,
        )
        if premise is None:
            return None
        return RecordDetailSnapshot(entity_type="premises", record_id=premise.id, premise=premise)

    def _detail_service_point(self, clean_id: str) -> RecordDetailSnapshot | None:
        sp = next(
            (s for s in self.service_points.values() if clean_id in (s.id, s.service_point_code)),
            None,
        )
        if sp is None:
            return None
        return RecordDetailSnapshot(
            entity_type="service_points",
            record_id=sp.id,
            service_point=sp,
            premise=self.premises.get(sp.premise_code) if sp.premise_code else None,
            consumer=self.consumers.get(sp.account_number) if sp.account_number else None,
            grid_topology=self.grid_topology.get(sp.service_point_code),
        )

    def _detail_meter_asset(self, clean_id: str) -> RecordDetailSnapshot | None:
        meter = next(
            (m for m in self.meters.values() if clean_id in (m.id, m.meter_serial)),
            None,
        )
        if meter is None:
            return None
        dlvs = tuple(
            d for d in self.deliveries.values() if d.source_ref_id in (meter.id, meter.meter_serial)
        )
        hb = self.hes_bindings.get(meter.meter_serial)
        batches = (
            tuple(b for b in self.batches.values() if b.hes_vendor == hb.hes_vendor)
            if hb is not None
            else ()
        )
        sp_code = meter.service_point_code
        return RecordDetailSnapshot(
            entity_type="meter_assets",
            record_id=meter.id,
            meter_asset=meter,
            hes_binding=hb,
            service_point=self.service_points.get(sp_code) if sp_code else None,
            grid_topology=self.grid_topology.get(sp_code) if sp_code else None,
            batches=batches,
            deliveries=dlvs,
        )

    def _detail_hes_binding(self, clean_id: str) -> RecordDetailSnapshot | None:
        hb = next(
            (b for b in self.hes_bindings.values() if clean_id in (b.id, b.meter_serial)),
            None,
        )
        if hb is None:
            return None
        return RecordDetailSnapshot(
            entity_type="meter_hes_bindings",
            record_id=hb.id,
            hes_binding=hb,
            meter_asset=self.meters.get(hb.meter_serial),
        )

    def _detail_grid_topology(self, clean_id: str) -> RecordDetailSnapshot | None:
        gt = next(
            (g for g in self.grid_topology.values() if clean_id in (g.id, g.service_point_code)),
            None,
        )
        if gt is None:
            return None
        return RecordDetailSnapshot(
            entity_type="grid_topology",
            record_id=gt.id,
            grid_topology=gt,
            service_point=self.service_points.get(gt.service_point_code),
        )

    def _detail_service_order(self, clean_id: str) -> RecordDetailSnapshot | None:
        so = next(
            (o for o in self.service_orders.values() if clean_id in (o.id, o.external_order_id)),
            None,
        )
        if so is None:
            return None
        dlvs = tuple(
            d
            for d in self.deliveries.values()
            if d.source_ref_id == so.id
            or (so.correlation_id is not None and d.correlation_id == so.correlation_id)
        )
        return RecordDetailSnapshot(
            entity_type="service_orders", record_id=so.id, service_order=so, deliveries=dlvs
        )

    def _detail_work_order(self, clean_id: str) -> RecordDetailSnapshot | None:
        wo = next(
            (w for w in self.work_orders.values() if clean_id in (w.id, w.external_work_order_id)),
            None,
        )
        if wo is None:
            return None
        dlvs = tuple(
            d
            for d in self.deliveries.values()
            if d.source_ref_id == wo.id
            or (wo.correlation_id is not None and d.correlation_id == wo.correlation_id)
        )
        return RecordDetailSnapshot(
            entity_type="work_orders", record_id=wo.id, work_order=wo, deliveries=dlvs
        )

    def _detail_device_command(self, clean_id: str) -> RecordDetailSnapshot | None:
        dc = next(
            (c for c in self.device_commands.values() if clean_id in (c.id, c.external_command_id)),
            None,
        )
        if dc is None:
            return None
        batch = self.device_command_batches.get(dc.batch_id)
        raw_ev = (
            self.raw_events.get(batch.raw_event_id)
            if batch is not None and batch.raw_event_id is not None
            else None
        )
        dlvs = tuple(
            d
            for d in self.deliveries.values()
            if d.id in (dc.hes_delivery_ledger_id, dc.mdm_callback_delivery_id)
            or d.source_ref_id == dc.batch_id
        )
        return RecordDetailSnapshot(
            entity_type="device_commands",
            record_id=dc.id,
            device_command=dc,
            device_command_batch=batch,
            raw_event=raw_ev,
            deliveries=dlvs,
            workflow_id=batch.temporal_workflow_id if batch is not None else None,
        )

    def _detail_meter_event(self, clean_id: str) -> RecordDetailSnapshot | None:
        meter_event = next(
            (ev for ev in self.meter_events.values() if clean_id in (ev.id, ev.external_event_id)),
            None,
        )
        if meter_event is None:
            return None
        dlvs = tuple(
            sorted(
                (
                    d
                    for d in self.deliveries.values()
                    if delivery_contains_meter_event(
                        d, event_id=meter_event.id, external_event_id=meter_event.external_event_id
                    )
                ),
                key=lambda d: (d.created_at_utc, d.id),
            )
        )
        first_dlv = next((d for d in dlvs if d.correlation_id and d.correlation_id.strip()), None)
        raw_event = (
            next(
                (
                    r
                    for r in self.raw_events.values()
                    if first_dlv.correlation_id is not None
                    and r.correlation_id == first_dlv.correlation_id
                ),
                None,
            )
            if first_dlv is not None
            else None
        )
        resolved_wf_id = meter_event.escalation_group_workflow_id
        if resolved_wf_id is None and first_dlv is not None:
            resolved_wf_id = EnergyDeliveryWorkflowIdResolver().derive_workflow_id(first_dlv)
        meter = self.meters.get(meter_event.meter_serial)
        sp_code = meter_event.service_point_id or (meter.service_point_code if meter else None)
        sp = self.service_points.get(sp_code) if sp_code else None
        return RecordDetailSnapshot(
            entity_type="meter_events",
            record_id=meter_event.id,
            meter_event=meter_event,
            meter_asset=meter,
            hes_binding=self.hes_bindings.get(meter_event.meter_serial),
            service_point=sp,
            grid_topology=self.grid_topology.get(sp_code) if sp_code else None,
            premise=self.premises.get(sp.premise_code) if sp and sp.premise_code else None,
            consumer=(self.consumers.get(sp.account_number) if sp and sp.account_number else None),
            raw_event=raw_event,
            deliveries=dlvs,
            workflow_id=resolved_wf_id,
        )

    async def get_record_detail_snapshot(
        self, *, entity_type: str, record_id: str
    ) -> RecordDetailSnapshot | None:
        clean_type = _ENTITY_ALIASES.get(entity_type.strip().lower())
        clean_id = record_id.strip()
        if clean_type is None or not clean_id:
            return None
        loaders: dict[str, Callable[[str], RecordDetailSnapshot | None]] = {
            "consumers": self._detail_consumer,
            "premises": self._detail_premise,
            "service_points": self._detail_service_point,
            "meter_assets": self._detail_meter_asset,
            "meter_hes_bindings": self._detail_hes_binding,
            "grid_topology": self._detail_grid_topology,
            "service_orders": self._detail_service_order,
            "work_orders": self._detail_work_order,
            "device_commands": self._detail_device_command,
            "meter_events": self._detail_meter_event,
        }
        loader = loaders.get(clean_type)
        return loader(clean_id) if loader is not None else None
