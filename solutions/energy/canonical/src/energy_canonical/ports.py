"""Pure domain repository Protocols for Energy vertical entities."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime
from typing import Protocol

from energy_canonical.enums import (
    DeviceCommandStatus,
    ExtractionSliceStatus,
    MeterEventCategory,
)
from energy_canonical.models.batch_manifest import BatchManifest
from energy_canonical.models.consumer import Consumer
from energy_canonical.models.disconnect import (
    DeviceCommand,
    DeviceCommandBatch,
    DisconnectPolicy,
    UtilityCalendarEvent,
)
from energy_canonical.models.extraction import ExtractionJob, ExtractionSlice
from energy_canonical.models.grid_topology import GridTopology
from energy_canonical.models.meter_asset import (
    MeterAsset,
    MeterAssetVeeSnapshot,
    MeterTopologySnapshot,
)
from energy_canonical.models.meter_event import MeterEvent
from energy_canonical.models.meter_hes_binding import MeterHesBinding
from energy_canonical.models.premise import Premise
from energy_canonical.models.service_point import ServicePoint
from energy_canonical.models.transactional import ServiceOrder, WorkOrder
from seedwork import DomainError, Result


class MeterAssetRepositoryPort(Protocol):
    """Port for pure SCD Type-2 MeterAsset persistence and AMI/Outage read projections."""

    async def get_current_by_serial(self, meter_serial: str) -> MeterAsset | None: ...

    async def get_current_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterAsset]: ...

    async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None: ...

    async def upsert_scd2(self, asset: MeterAsset) -> Result[MeterAsset, DomainError]: ...

    async def list_vee_snapshots_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Sequence[MeterAssetVeeSnapshot]: ...

    async def get_current_topology_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterTopologySnapshot]: ...


class ConsumerRepositoryPort(Protocol):
    """Port for authoritative Consumer (Customer / Billing Account) persistence."""

    async def get_by_id(self, consumer_id: str) -> Consumer | None: ...

    async def get_by_account_number(self, account_number: str) -> Consumer | None: ...

    async def get_by_account_numbers(
        self, account_numbers: Sequence[str]
    ) -> Mapping[str, Consumer]: ...

    async def upsert(self, consumer: Consumer) -> Result[Consumer, DomainError]: ...


class PremiseRepositoryPort(Protocol):
    """Port for authoritative Premise persistence keyed by business ``premise_code``."""

    async def get_by_id(self, premise_id: str) -> Premise | None: ...

    async def get_by_code(self, premise_code: str) -> Premise | None: ...

    async def upsert(self, premise: Premise) -> Result[Premise, DomainError]: ...


class ServicePointRepositoryPort(Protocol):
    """Port for authoritative ServicePoint persistence keyed by business ``service_point_code``."""

    async def get_by_id(self, service_point_id: str) -> ServicePoint | None: ...

    async def get_by_code(self, service_point_code: str) -> ServicePoint | None: ...

    async def get_by_codes(
        self, service_point_codes: Sequence[str]
    ) -> Mapping[str, ServicePoint]: ...

    async def upsert(self, service_point: ServicePoint) -> Result[ServicePoint, DomainError]: ...


class MeterHesBindingRepositoryPort(Protocol):
    """Port for operational Meter-to-HES routing bindings (AMI extraction, replay, commands)."""

    async def get_by_serial(self, meter_serial: str) -> MeterHesBinding | None: ...

    async def get_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterHesBinding]: ...

    async def list_by_hes(
        self,
        hes_vendor: str,
        hes_endpoint_key: str | None = None,
        *,
        limit: int = 5000,
        after_id: str | None = None,
    ) -> Sequence[MeterHesBinding]: ...

    async def upsert(self, binding: MeterHesBinding) -> Result[MeterHesBinding, DomainError]: ...


class GridTopologyRepositoryPort(Protocol):
    """Port for GIS electrical network topology (Substation -> Feeder -> Transformer)."""

    async def get_by_service_point_code(self, service_point_code: str) -> GridTopology | None: ...

    async def upsert(self, topology: GridTopology) -> Result[GridTopology, DomainError]: ...


class BatchManifestRepositoryPort(Protocol):
    """Port for zero-loss AMI BatchManifest persistence."""

    async def get_by_id(self, batch_id: str) -> BatchManifest | None: ...

    async def get_by_bronze_sha256(self, bronze_sha256: str) -> BatchManifest | None: ...

    async def save(self, manifest: BatchManifest) -> Result[BatchManifest, DomainError]: ...


class ServiceOrderRepositoryPort(Protocol):
    """Port for authoritative canonical ServiceOrder persistence."""

    async def get_by_id(self, order_id: str) -> ServiceOrder | None: ...

    async def get_by_external_id(self, external_order_id: str) -> ServiceOrder | None: ...

    async def upsert(self, order: ServiceOrder) -> Result[ServiceOrder, DomainError]: ...


class WorkOrderRepositoryPort(Protocol):
    """Port for authoritative canonical WorkOrder persistence."""

    async def get_by_id(self, work_order_id: str) -> WorkOrder | None: ...

    async def get_by_external_id(self, external_work_order_id: str) -> WorkOrder | None: ...

    async def upsert(self, order: WorkOrder) -> Result[WorkOrder, DomainError]: ...


class MeterEventRepositoryPort(Protocol):
    """Port for high-throughput canonical MeterEvent upserts and two-phase lease escalation sweeps."""

    async def get_by_external_id(self, external_event_id: str) -> MeterEvent | None: ...

    async def bulk_upsert(
        self, records: Sequence[MeterEvent]
    ) -> Result[tuple[MeterEvent, ...], DomainError]: ...

    async def claim_overdue_open_events(
        self,
        *,
        older_than_utc: datetime,
        escalation_workflow_id: str,
        now_utc: datetime,
        lease_expires_at_utc: datetime,
        event_category: MeterEventCategory | None = None,
        limit: int = 500,
    ) -> Result[tuple[MeterEvent, ...], DomainError]: ...

    async def confirm_escalated(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
        escalated_at_utc: datetime,
    ) -> Result[int, DomainError]: ...

    async def release_escalation_claim(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
    ) -> Result[int, DomainError]: ...

    async def mark_resolved(
        self,
        *,
        external_event_id: str,
        resolved_at_utc: datetime,
    ) -> Result[MeterEvent, DomainError]: ...

    async def list_open_event_meter_serials(
        self,
        meter_serials: Sequence[str],
        *,
        event_category: MeterEventCategory | None = None,
    ) -> frozenset[str]: ...


class ExtractionJobRepositoryPort(Protocol):
    """Port for multi-HES MDM scatter-gather ExtractionJob and ExtractionSlice tracking."""

    async def save_job(self, job: ExtractionJob) -> Result[ExtractionJob, DomainError]: ...

    async def get_job_by_id(self, job_id: str) -> ExtractionJob | None: ...

    async def get_job_by_correlation_id(self, correlation_id: str) -> ExtractionJob | None: ...

    async def list_slices_by_job_id(self, job_id: str) -> Sequence[ExtractionSlice]: ...

    async def get_slice_by_id(self, slice_id: str) -> ExtractionSlice | None: ...

    async def save_slices(
        self, slices: Sequence[ExtractionSlice]
    ) -> Result[tuple[ExtractionSlice, ...], DomainError]: ...

    async def update_slice_status(
        self,
        *,
        slice_id: str,
        status: ExtractionSliceStatus,
        batch_manifest_id: str | None = None,
        error_code: str | None = None,
        error_detail: str | None = None,
        updated_at_utc: datetime | None = None,
    ) -> Result[ExtractionSlice, DomainError]: ...

    async def find_open_slices_for_window(
        self,
        *,
        hes_vendor: str,
        hes_endpoint_key: str,
        window_start_utc: datetime,
        window_end_utc: datetime,
        limit: int = 500,
    ) -> Sequence[ExtractionSlice]: ...


class DisconnectPolicyRepositoryPort(Protocol):
    """Repository port for DB-configurable Disconnect Policies and Utility Calendar Events."""

    async def get_policy(
        self, policy_key: str = "credit_disconnect_default"
    ) -> DisconnectPolicy | None: ...

    async def save_policy(
        self, policy: DisconnectPolicy
    ) -> Result[DisconnectPolicy, DomainError]: ...

    async def list_calendar_events(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        active_only: bool = True,
    ) -> tuple[UtilityCalendarEvent, ...]: ...

    async def save_calendar_event(
        self, event: UtilityCalendarEvent
    ) -> Result[UtilityCalendarEvent, DomainError]: ...

    async def delete_calendar_event(self, event_id: str) -> Result[bool, DomainError]: ...


class DeviceCommandRepositoryPort(Protocol):
    """Repository port for durable multi-meter DeviceCommandBatch & DeviceCommand execution."""

    async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None: ...

    async def get_batches_by_ids(
        self, batch_ids: Sequence[str]
    ) -> tuple[DeviceCommandBatch, ...]: ...

    async def get_batch_by_external_id(
        self, *, source_system: str, external_batch_id: str
    ) -> DeviceCommandBatch | None: ...

    async def get_batch_by_workflow_id(
        self, temporal_workflow_id: str
    ) -> DeviceCommandBatch | None: ...

    async def save_batch(
        self, batch: DeviceCommandBatch
    ) -> Result[DeviceCommandBatch, DomainError]: ...

    async def create_batch_with_commands(
        self,
        batch: DeviceCommandBatch,
        commands: Sequence[DeviceCommand],
    ) -> Result[tuple[DeviceCommandBatch, tuple[DeviceCommand, ...]], DomainError]: ...

    async def save_commands(
        self, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommand, ...], DomainError]: ...

    async def get_command_by_id(self, command_id: str) -> DeviceCommand | None: ...

    async def get_commands_by_ids(
        self, command_ids: Sequence[str]
    ) -> tuple[DeviceCommand, ...]: ...

    async def get_command_by_hes_command_id(
        self, *, hes_vendor: str, hes_command_id: str
    ) -> DeviceCommand | None: ...

    async def list_commands_by_batch(
        self,
        batch_id: str,
        *,
        limit: int = 5000,
        offset: int = 0,
    ) -> tuple[DeviceCommand, ...]: ...

    async def list_commands_by_batch_and_status(
        self,
        batch_id: str,
        statuses: Sequence[DeviceCommandStatus],
        *,
        limit: int = 5000,
        offset: int = 0,
    ) -> tuple[DeviceCommand, ...]: ...

    async def list_pending_commands_for_hes(
        self,
        batch_id: str,
        *,
        hes_vendor: str,
        hes_connection_id: str | None = None,
        limit: int = 50,
    ) -> tuple[DeviceCommand, ...]: ...

    async def list_commands_by_batch_and_accounts(
        self,
        batch_id: str,
        account_numbers: Sequence[str],
    ) -> tuple[DeviceCommand, ...]: ...

    async def count_commands_by_status(
        self, batch_id: str
    ) -> Mapping[DeviceCommandStatus, int]: ...

    async def list_active_commands_by_account(
        self, account_number: str
    ) -> tuple[DeviceCommand, ...]: ...
