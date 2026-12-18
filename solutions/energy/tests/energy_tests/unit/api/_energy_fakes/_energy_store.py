"""Typed in-memory EnergyOpsStorePort composition root for Energy API unit tests."""

from __future__ import annotations

from collections.abc import Sequence

from audit import RawEventAudit
from delivery_ledger import DeliveryLedgerEntry
from energy.api.ports import EnergyOpsStorePort
from energy.entities.models import (
    BatchManifest,
    Consumer,
    DeviceCommand,
    DeviceCommandBatch,
    ExtractionJob,
    ExtractionSlice,
    GridTopology,
    MeterAsset,
    MeterEvent,
    MeterHesBinding,
    OrphanCheckSummary,
    Premise,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)
from strace import TraceLineageItemDTO

from ._energy_store_lineage import _EnergyStoreLineageMixin
from ._energy_store_lists import _EnergyStoreListsMixin
from ._energy_store_queries import _EnergyStoreQueriesMixin
from ._energy_store_records import _EnergyStoreRecordsMixin


class InMemoryEnergyOpsStore(
    _EnergyStoreQueriesMixin,
    _EnergyStoreListsMixin,
    _EnergyStoreLineageMixin,
    _EnergyStoreRecordsMixin,
    EnergyOpsStorePort,
):
    """Typed in-memory EnergyOpsStorePort fake composed from SRP query/list/lineage/detail mixins."""

    def __init__(
        self,
        *,
        batches: Sequence[BatchManifest] = (),
        jobs: Sequence[ExtractionJob] = (),
        slices: Sequence[ExtractionSlice] = (),
        deliveries: Sequence[DeliveryLedgerEntry] = (),
        meter_events: Sequence[MeterEvent] = (),
        consumers: Sequence[Consumer] = (),
        premises: Sequence[Premise] = (),
        service_points: Sequence[ServicePoint] = (),
        meters: Sequence[MeterAsset] = (),
        hes_bindings: Sequence[MeterHesBinding] = (),
        grid_topology: Sequence[GridTopology] = (),
        service_orders: Sequence[ServiceOrder] = (),
        work_orders: Sequence[WorkOrder] = (),
        device_commands: Sequence[DeviceCommand] = (),
        device_command_batches: Sequence[DeviceCommandBatch] = (),
        raw_events: Sequence[RawEventAudit] = (),
        traces: Sequence[TraceLineageItemDTO] = (),
    ) -> None:
        self.batches: dict[str, BatchManifest] = {b.id: b for b in batches}
        self.jobs: dict[str, ExtractionJob] = {j.id: j for j in jobs}
        self.slices: dict[str, ExtractionSlice] = {s.id: s for s in slices}
        self.deliveries: dict[str, DeliveryLedgerEntry] = {d.id: d for d in deliveries}
        self.meter_events: dict[str, MeterEvent] = {ev.id: ev for ev in meter_events}
        self.consumers: dict[str, Consumer] = {c.account_number: c for c in consumers}
        self.premises: dict[str, Premise] = {p.premise_code: p for p in premises}
        self.service_points: dict[str, ServicePoint] = {
            sp.service_point_code: sp for sp in service_points
        }
        self.meters: dict[str, MeterAsset] = {m.meter_serial: m for m in meters}
        self.hes_bindings: dict[str, MeterHesBinding] = {hb.meter_serial: hb for hb in hes_bindings}
        self.grid_topology: dict[str, GridTopology] = {
            gt.service_point_code: gt for gt in grid_topology
        }
        self.service_orders: dict[str, ServiceOrder] = {s.id: s for s in service_orders}
        self.work_orders: dict[str, WorkOrder] = {w.id: w for w in work_orders}
        self.device_commands: dict[str, DeviceCommand] = {c.id: c for c in device_commands}
        self.device_command_batches: dict[str, DeviceCommandBatch] = {
            b.id: b for b in device_command_batches
        }
        self.raw_events: dict[str, RawEventAudit] = {r.id: r for r in raw_events}
        self.traces: list[TraceLineageItemDTO] = list(traces)

    async def get_orphan_quality_checks(self) -> tuple[OrphanCheckSummary, ...]:
        missing_sp = [
            m.meter_serial
            for m in self.meters.values()
            if m.is_current
            and m.service_point_code is not None
            and m.service_point_code not in self.service_points
        ]
        missing_hb = [
            m.meter_serial
            for m in self.meters.values()
            if m.is_current and m.meter_serial not in self.hes_bindings
        ]
        missing_prem = [
            sp.service_point_code
            for sp in self.service_points.values()
            if sp.premise_code is not None and sp.premise_code not in self.premises
        ]
        missing_csm = [
            sp.service_point_code
            for sp in self.service_points.values()
            if sp.account_number is not None and sp.account_number not in self.consumers
        ]
        missing_gt_sp = [
            gt.service_point_code
            for gt in self.grid_topology.values()
            if gt.service_point_code not in self.service_points
        ]
        return (
            OrphanCheckSummary(
                check_key="meter_assets_missing_service_point",
                label="Meter Assets referencing un-synced Service Points",
                source_entity_key="meter_assets",
                target_entity_key="service_points",
                orphan_count=len(missing_sp),
                sample_keys=tuple(missing_sp[:25]),
            ),
            OrphanCheckSummary(
                check_key="meter_assets_missing_hes_binding",
                label="Active Meter Assets without a Head-End System routing binding",
                source_entity_key="meter_assets",
                target_entity_key="meter_hes_bindings",
                orphan_count=len(missing_hb),
                sample_keys=tuple(missing_hb[:25]),
            ),
            OrphanCheckSummary(
                check_key="service_points_missing_premise",
                label="Service Points referencing un-synced Premises",
                source_entity_key="service_points",
                target_entity_key="premises",
                orphan_count=len(missing_prem),
                sample_keys=tuple(missing_prem[:25]),
            ),
            OrphanCheckSummary(
                check_key="service_points_missing_consumer",
                label="Service Points referencing un-synced Consumer accounts",
                source_entity_key="service_points",
                target_entity_key="consumers",
                orphan_count=len(missing_csm),
                sample_keys=tuple(missing_csm[:25]),
            ),
            OrphanCheckSummary(
                check_key="grid_topology_missing_service_point",
                label="Grid Topology records referencing un-synced Service Points",
                source_entity_key="grid_topology",
                target_entity_key="service_points",
                orphan_count=len(missing_gt_sp),
                sample_keys=tuple(missing_gt_sp[:25]),
            ),
        )
