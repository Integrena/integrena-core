"""In-memory EnergyOpsStorePort mixin for canonical entity lists and orphan quality checks."""

from __future__ import annotations

from energy.entities.models import (
    Consumer,
    DeviceCommand,
    DeviceCommandBatch,
    GridTopology,
    MeterAsset,
    MeterHesBinding,
    Premise,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)
from http_api import OpsPage


class _EnergyStoreListsMixin:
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

    async def list_meter_assets(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[MeterAsset]:
        items = list(self.meters.values())
        if hes_vendor:
            norm_v = hes_vendor.strip().lower()
            matching_serials = {
                s for s, hb in self.hes_bindings.items() if hb.hes_vendor.lower() == norm_v
            }
            items = [m for m in items if m.meter_serial in matching_serials]
        if source_connection_id:
            items = [m for m in items if m.source_connection_id == source_connection_id.strip()]
        if status:
            items = [m for m in items if m.lifecycle_status.value == status.strip().upper()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                m
                for m in items
                if q in m.id.lower()
                or q in m.meter_serial.lower()
                or (m.service_point_code is not None and q in m.service_point_code.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_consumers(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[Consumer]:
        items = list(self.consumers.values())
        if source_connection_id:
            items = [c for c in items if c.source_connection_id == source_connection_id.strip()]
        if status:
            items = [c for c in items if c.lifecycle_status.value == status.strip().upper()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                c
                for c in items
                if q in c.id.lower()
                or q in c.account_number.lower()
                or (c.billing_cycle is not None and q in c.billing_cycle.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_premises(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[Premise]:
        items = list(self.premises.values())
        if source_connection_id:
            items = [p for p in items if p.source_connection_id == source_connection_id.strip()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                p
                for p in items
                if q in p.id.lower()
                or q in p.premise_code.lower()
                or (p.city is not None and q in p.city.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_service_points(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ServicePoint]:
        items = list(self.service_points.values())
        if source_connection_id:
            items = [sp for sp in items if sp.source_connection_id == source_connection_id.strip()]
        if status:
            items = [sp for sp in items if sp.lifecycle_status.value == status.strip().upper()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                sp
                for sp in items
                if q in sp.id.lower()
                or q in sp.service_point_code.lower()
                or (sp.premise_code is not None and q in sp.premise_code.lower())
                or (sp.account_number is not None and q in sp.account_number.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_meter_hes_bindings(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[MeterHesBinding]:
        items = list(self.hes_bindings.values())
        if source_connection_id:
            items = [hb for hb in items if hb.source_connection_id == source_connection_id.strip()]
        if hes_vendor:
            items = [hb for hb in items if hb.hes_vendor == hes_vendor.strip().lower()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                hb
                for hb in items
                if q in hb.id.lower()
                or q in hb.meter_serial.lower()
                or q in hb.hes_endpoint_key.lower()
                or q in hb.hes_device_id.lower()
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_grid_topology(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[GridTopology]:
        items = list(self.grid_topology.values())
        if source_connection_id:
            items = [gt for gt in items if gt.source_connection_id == source_connection_id.strip()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                gt
                for gt in items
                if q in gt.id.lower()
                or q in gt.service_point_code.lower()
                or (gt.feeder_id is not None and q in gt.feeder_id.lower())
                or (gt.transformer_id is not None and q in gt.transformer_id.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_service_orders(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[ServiceOrder]:
        items = list(self.service_orders.values())
        if source_connection_id:
            items = [o for o in items if o.source_connection_id == source_connection_id.strip()]
        if status:
            items = [o for o in items if o.status.value == status.strip().upper()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                o
                for o in items
                if q in o.id.lower()
                or q in o.external_order_id.lower()
                or q in o.service_point_id.lower()
                or (o.meter_serial is not None and q in o.meter_serial.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_work_orders(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[WorkOrder]:
        items = list(self.work_orders.values())
        if source_connection_id:
            items = [w for w in items if w.source_connection_id == source_connection_id.strip()]
        if status:
            items = [w for w in items if w.status.value == status.strip().upper()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                w
                for w in items
                if q in w.id.lower()
                or q in w.external_work_order_id.lower()
                or q in w.service_point_id.lower()
                or (w.meter_serial is not None and q in w.meter_serial.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_device_commands(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeviceCommand]:
        items = list(self.device_commands.values())
        if status and status.strip():
            items = [c for c in items if c.status.value == status.strip().upper()]
        if hes_vendor and hes_vendor.strip():
            items = [c for c in items if c.hes_vendor == hes_vendor.strip().lower()]
        if batch_id and batch_id.strip():
            items = [c for c in items if c.batch_id == batch_id.strip()]
        if query and query.strip():
            q = query.strip().lower()
            items = [
                c
                for c in items
                if q in c.id.lower()
                or q in c.external_command_id.lower()
                or q in c.meter_serial.lower()
                or (c.account_number is not None and q in c.account_number.lower())
            ]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_device_command_batches(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeviceCommandBatch]:
        items = list(self.device_command_batches.values())
        if status and status.strip():
            items = [b for b in items if b.status.value == status.strip().upper()]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))
