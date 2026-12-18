"""Concurrency-safe DatabaseProvider repository adapters for Energy vertical repositories."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime

from database import SessionProviderPort, run_db_read, run_db_write_result
from energy.entities.models import (
    BatchManifest,
    BatchManifestRepositoryPort,
    Consumer,
    ConsumerRepositoryPort,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandRepositoryPort,
    DeviceCommandStatus,
    DisconnectPolicy,
    DisconnectPolicyRepositoryPort,
    ExtractionJob,
    ExtractionJobRepositoryPort,
    ExtractionSlice,
    ExtractionSliceStatus,
    GridTopology,
    GridTopologyRepositoryPort,
    MeterAsset,
    MeterAssetRepositoryPort,
    MeterAssetVeeSnapshot,
    MeterEvent,
    MeterEventCategory,
    MeterEventRepositoryPort,
    MeterHesBinding,
    MeterHesBindingRepositoryPort,
    MeterTopologySnapshot,
    Premise,
    PremiseRepositoryPort,
    ServiceOrder,
    ServiceOrderRepositoryPort,
    ServicePoint,
    ServicePointRepositoryPort,
    UtilityCalendarEvent,
    WorkOrder,
    WorkOrderRepositoryPort,
)
from energy.entities.repositories.batch_manifest_repository import (
    SqlAlchemyBatchManifestRepository,
)
from energy.entities.repositories.consumer_repository import SqlAlchemyConsumerRepository
from energy.entities.repositories.device_command_repository import (
    SqlAlchemyDeviceCommandRepository,
)
from energy.entities.repositories.disconnect_policy_repository import (
    SqlAlchemyDisconnectPolicyRepository,
)
from energy.entities.repositories.extraction_job_repository import (
    SqlAlchemyExtractionJobRepository,
)
from energy.entities.repositories.grid_topology_repository import SqlAlchemyGridTopologyRepository
from energy.entities.repositories.meter_asset_repository import SqlAlchemyMeterAssetRepository
from energy.entities.repositories.meter_event_repository import SqlAlchemyMeterEventRepository
from energy.entities.repositories.meter_hes_binding_repository import (
    SqlAlchemyMeterHesBindingRepository,
)
from energy.entities.repositories.premise_repository import SqlAlchemyPremiseRepository
from energy.entities.repositories.service_point_repository import SqlAlchemyServicePointRepository
from energy.entities.repositories.transactional_repositories import (
    SqlAlchemyServiceOrderRepository,
    SqlAlchemyWorkOrderRepository,
)
from seedwork import DomainError, Result


class DatabaseProviderMeterAssetRepository(MeterAssetRepositoryPort):
    """Session-per-operation MeterAssetRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_current_by_serial(self, meter_serial: str) -> MeterAsset | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterAssetRepository(s).get_current_by_serial(meter_serial),
        )

    async def get_current_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterAsset]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterAssetRepository(s).get_current_by_serials(meter_serials),
        )

    async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterAssetRepository(s).get_effective_at(meter_serial, at_utc),
        )

    async def upsert_scd2(self, asset: MeterAsset) -> Result[MeterAsset, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyMeterAssetRepository(s).upsert_scd2(asset)
        )

    async def list_vee_snapshots_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Sequence[MeterAssetVeeSnapshot]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterAssetRepository(s).list_vee_snapshots_by_serials(
                meter_serials
            ),
        )

    async def get_current_topology_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterTopologySnapshot]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterAssetRepository(s).get_current_topology_by_serials(
                meter_serials
            ),
        )


class DatabaseProviderMeterEventRepository(MeterEventRepositoryPort):
    """Session-per-operation MeterEventRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_by_external_id(self, external_event_id: str) -> MeterEvent | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterEventRepository(s).get_by_external_id(external_event_id),
        )

    async def bulk_upsert(
        self, records: Sequence[MeterEvent]
    ) -> Result[tuple[MeterEvent, ...], DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyMeterEventRepository(s).bulk_upsert(records)
        )

    async def claim_overdue_open_events(
        self,
        *,
        older_than_utc: datetime,
        escalation_workflow_id: str,
        now_utc: datetime,
        lease_expires_at_utc: datetime,
        event_category: MeterEventCategory | None = None,
        limit: int = 500,
    ) -> Result[tuple[MeterEvent, ...], DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyMeterEventRepository(s).claim_overdue_open_events(
                older_than_utc=older_than_utc,
                escalation_workflow_id=escalation_workflow_id,
                now_utc=now_utc,
                lease_expires_at_utc=lease_expires_at_utc,
                event_category=event_category,
                limit=limit,
            ),
        )

    async def confirm_escalated(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
        escalated_at_utc: datetime,
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyMeterEventRepository(s).confirm_escalated(
                event_ids=event_ids,
                escalation_workflow_id=escalation_workflow_id,
                escalated_at_utc=escalated_at_utc,
            ),
        )

    async def release_escalation_claim(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
    ) -> Result[int, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyMeterEventRepository(s).release_escalation_claim(
                event_ids=event_ids,
                escalation_workflow_id=escalation_workflow_id,
            ),
        )

    async def mark_resolved(
        self,
        *,
        external_event_id: str,
        resolved_at_utc: datetime,
    ) -> Result[MeterEvent, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyMeterEventRepository(s).mark_resolved(
                external_event_id=external_event_id,
                resolved_at_utc=resolved_at_utc,
            ),
        )

    async def list_open_event_meter_serials(
        self,
        meter_serials: Sequence[str],
        *,
        event_category: MeterEventCategory | None = None,
    ) -> frozenset[str]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterEventRepository(s).list_open_event_meter_serials(
                meter_serials, event_category=event_category
            ),
        )


class DatabaseProviderExtractionJobRepository(ExtractionJobRepositoryPort):
    """Session-per-operation ExtractionJobRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def save_job(self, job: ExtractionJob) -> Result[ExtractionJob, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyExtractionJobRepository(s).save_job(job)
        )

    async def get_job_by_id(self, job_id: str) -> ExtractionJob | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyExtractionJobRepository(s).get_job_by_id(job_id)
        )

    async def get_job_by_correlation_id(self, correlation_id: str) -> ExtractionJob | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyExtractionJobRepository(s).get_job_by_correlation_id(
                correlation_id
            ),
        )

    async def list_slices_by_job_id(self, job_id: str) -> Sequence[ExtractionSlice]:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyExtractionJobRepository(s).list_slices_by_job_id(job_id)
        )

    async def get_slice_by_id(self, slice_id: str) -> ExtractionSlice | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyExtractionJobRepository(s).get_slice_by_id(slice_id)
        )

    async def save_slices(
        self, slices: Sequence[ExtractionSlice]
    ) -> Result[tuple[ExtractionSlice, ...], DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyExtractionJobRepository(s).save_slices(slices)
        )

    async def update_slice_status(
        self,
        *,
        slice_id: str,
        status: ExtractionSliceStatus,
        batch_manifest_id: str | None = None,
        error_code: str | None = None,
        error_detail: str | None = None,
        updated_at_utc: datetime | None = None,
    ) -> Result[ExtractionSlice, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyExtractionJobRepository(s).update_slice_status(
                slice_id=slice_id,
                status=status,
                batch_manifest_id=batch_manifest_id,
                error_code=error_code,
                error_detail=error_detail,
                updated_at_utc=updated_at_utc,
            ),
        )

    async def find_open_slices_for_window(
        self,
        *,
        hes_vendor: str,
        hes_endpoint_key: str,
        window_start_utc: datetime,
        window_end_utc: datetime,
        limit: int = 500,
    ) -> Sequence[ExtractionSlice]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyExtractionJobRepository(s).find_open_slices_for_window(
                hes_vendor=hes_vendor,
                hes_endpoint_key=hes_endpoint_key,
                window_start_utc=window_start_utc,
                window_end_utc=window_end_utc,
                limit=limit,
            ),
        )


class DatabaseProviderServiceOrderRepository(ServiceOrderRepositoryPort):
    """Session-per-operation ServiceOrderRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_by_id(self, order_id: str) -> ServiceOrder | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyServiceOrderRepository(s).get_by_id(order_id)
        )

    async def get_by_external_id(self, external_order_id: str) -> ServiceOrder | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyServiceOrderRepository(s).get_by_external_id(external_order_id),
        )

    async def upsert(self, order: ServiceOrder) -> Result[ServiceOrder, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyServiceOrderRepository(s).upsert(order)
        )


class DatabaseProviderWorkOrderRepository(WorkOrderRepositoryPort):
    """Session-per-operation WorkOrderRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_by_id(self, work_order_id: str) -> WorkOrder | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyWorkOrderRepository(s).get_by_id(work_order_id)
        )

    async def get_by_external_id(self, external_work_order_id: str) -> WorkOrder | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyWorkOrderRepository(s).get_by_external_id(external_work_order_id),
        )

    async def upsert(self, order: WorkOrder) -> Result[WorkOrder, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyWorkOrderRepository(s).upsert(order)
        )


class DatabaseProviderBatchManifestRepository(BatchManifestRepositoryPort):
    """Session-per-operation BatchManifestRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_by_id(self, batch_id: str) -> BatchManifest | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyBatchManifestRepository(s).get_by_id(batch_id)
        )

    async def get_by_bronze_sha256(self, bronze_sha256: str) -> BatchManifest | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyBatchManifestRepository(s).get_by_bronze_sha256(bronze_sha256),
        )

    async def save(self, manifest: BatchManifest) -> Result[BatchManifest, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyBatchManifestRepository(s).save(manifest)
        )


class DatabaseProviderConsumerRepository(ConsumerRepositoryPort):
    """Session-per-operation ConsumerRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_by_id(self, consumer_id: str) -> Consumer | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyConsumerRepository(s).get_by_id(consumer_id)
        )

    async def get_by_account_number(self, account_number: str) -> Consumer | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyConsumerRepository(s).get_by_account_number(account_number),
        )

    async def get_by_account_numbers(
        self, account_numbers: Sequence[str]
    ) -> Mapping[str, Consumer]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyConsumerRepository(s).get_by_account_numbers(account_numbers),
        )

    async def upsert(self, consumer: Consumer) -> Result[Consumer, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyConsumerRepository(s).upsert(consumer)
        )


class DatabaseProviderPremiseRepository(PremiseRepositoryPort):
    """Session-per-operation PremiseRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_by_id(self, premise_id: str) -> Premise | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyPremiseRepository(s).get_by_id(premise_id)
        )

    async def get_by_code(self, premise_code: str) -> Premise | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyPremiseRepository(s).get_by_code(premise_code)
        )

    async def upsert(self, premise: Premise) -> Result[Premise, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyPremiseRepository(s).upsert(premise)
        )


class DatabaseProviderServicePointRepository(ServicePointRepositoryPort):
    """Session-per-operation ServicePointRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_by_id(self, service_point_id: str) -> ServicePoint | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyServicePointRepository(s).get_by_id(service_point_id)
        )

    async def get_by_code(self, service_point_code: str) -> ServicePoint | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyServicePointRepository(s).get_by_code(service_point_code)
        )

    async def get_by_codes(self, service_point_codes: Sequence[str]) -> Mapping[str, ServicePoint]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyServicePointRepository(s).get_by_codes(service_point_codes),
        )

    async def upsert(self, service_point: ServicePoint) -> Result[ServicePoint, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyServicePointRepository(s).upsert(service_point)
        )


class DatabaseProviderMeterHesBindingRepository(MeterHesBindingRepositoryPort):
    """Session-per-operation MeterHesBindingRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_by_serial(self, meter_serial: str) -> MeterHesBinding | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterHesBindingRepository(s).get_by_serial(meter_serial),
        )

    async def get_by_serials(self, meter_serials: Sequence[str]) -> Mapping[str, MeterHesBinding]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterHesBindingRepository(s).get_by_serials(meter_serials),
        )

    async def list_by_hes(
        self,
        hes_vendor: str,
        hes_endpoint_key: str | None = None,
        *,
        limit: int = 5000,
        after_id: str | None = None,
    ) -> Sequence[MeterHesBinding]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyMeterHesBindingRepository(s).list_by_hes(
                hes_vendor, hes_endpoint_key, limit=limit, after_id=after_id
            ),
        )

    async def upsert(self, binding: MeterHesBinding) -> Result[MeterHesBinding, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyMeterHesBindingRepository(s).upsert(binding)
        )


class DatabaseProviderGridTopologyRepository(GridTopologyRepositoryPort):
    """Session-per-operation GridTopologyRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_by_service_point_code(self, service_point_code: str) -> GridTopology | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyGridTopologyRepository(s).get_by_service_point_code(
                service_point_code
            ),
        )

    async def upsert(self, topology: GridTopology) -> Result[GridTopology, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyGridTopologyRepository(s).upsert(topology)
        )


class DatabaseProviderDisconnectPolicyRepository(DisconnectPolicyRepositoryPort):
    """Session-per-operation DisconnectPolicyRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_policy(
        self, policy_key: str = "credit_disconnect_default"
    ) -> DisconnectPolicy | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyDisconnectPolicyRepository(s).get_policy(policy_key)
        )

    async def save_policy(self, policy: DisconnectPolicy) -> Result[DisconnectPolicy, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyDisconnectPolicyRepository(s).save_policy(policy)
        )

    async def list_calendar_events(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        active_only: bool = True,
    ) -> tuple[UtilityCalendarEvent, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDisconnectPolicyRepository(s).list_calendar_events(
                start_date=start_date, end_date=end_date, active_only=active_only
            ),
        )

    async def save_calendar_event(
        self, event: UtilityCalendarEvent
    ) -> Result[UtilityCalendarEvent, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyDisconnectPolicyRepository(s).save_calendar_event(event)
        )

    async def delete_calendar_event(self, event_id: str) -> Result[bool, DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyDisconnectPolicyRepository(s).delete_calendar_event(event_id),
        )


class DatabaseProviderDeviceCommandRepository(DeviceCommandRepositoryPort):
    """Session-per-operation DeviceCommandRepositoryPort backed by DatabaseProvider."""

    def __init__(self, db_provider: SessionProviderPort) -> None:
        self._db = db_provider

    async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyDeviceCommandRepository(s).get_batch_by_id(batch_id)
        )

    async def get_batches_by_ids(self, batch_ids: Sequence[str]) -> tuple[DeviceCommandBatch, ...]:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyDeviceCommandRepository(s).get_batches_by_ids(batch_ids)
        )

    async def get_batch_by_external_id(
        self, *, source_system: str, external_batch_id: str
    ) -> DeviceCommandBatch | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).get_batch_by_external_id(
                source_system=source_system, external_batch_id=external_batch_id
            ),
        )

    async def get_batch_by_workflow_id(
        self, temporal_workflow_id: str
    ) -> DeviceCommandBatch | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).get_batch_by_workflow_id(
                temporal_workflow_id
            ),
        )

    async def save_batch(
        self, batch: DeviceCommandBatch
    ) -> Result[DeviceCommandBatch, DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyDeviceCommandRepository(s).save_batch(batch)
        )

    async def create_batch_with_commands(
        self,
        batch: DeviceCommandBatch,
        commands: Sequence[DeviceCommand],
    ) -> Result[tuple[DeviceCommandBatch, tuple[DeviceCommand, ...]], DomainError]:
        return await run_db_write_result(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).create_batch_with_commands(
                batch, commands
            ),
        )

    async def save_commands(
        self, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommand, ...], DomainError]:
        return await run_db_write_result(
            self._db, lambda s: SqlAlchemyDeviceCommandRepository(s).save_commands(commands)
        )

    async def get_command_by_id(self, command_id: str) -> DeviceCommand | None:
        return await run_db_read(
            self._db, lambda s: SqlAlchemyDeviceCommandRepository(s).get_command_by_id(command_id)
        )

    async def get_commands_by_ids(self, command_ids: Sequence[str]) -> tuple[DeviceCommand, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).get_commands_by_ids(command_ids),
        )

    async def get_command_by_hes_command_id(
        self, *, hes_vendor: str, hes_command_id: str
    ) -> DeviceCommand | None:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).get_command_by_hes_command_id(
                hes_vendor=hes_vendor, hes_command_id=hes_command_id
            ),
        )

    async def list_commands_by_batch(
        self, batch_id: str, *, limit: int = 5000, offset: int = 0
    ) -> tuple[DeviceCommand, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).list_commands_by_batch(
                batch_id, limit=limit, offset=offset
            ),
        )

    async def list_commands_by_batch_and_status(
        self,
        batch_id: str,
        statuses: Sequence[DeviceCommandStatus],
        *,
        limit: int = 5000,
        offset: int = 0,
    ) -> tuple[DeviceCommand, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).list_commands_by_batch_and_status(
                batch_id, statuses, limit=limit, offset=offset
            ),
        )

    async def list_pending_commands_for_hes(
        self,
        batch_id: str,
        *,
        hes_vendor: str,
        hes_connection_id: str | None = None,
        limit: int = 50,
    ) -> tuple[DeviceCommand, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).list_pending_commands_for_hes(
                batch_id,
                hes_vendor=hes_vendor,
                hes_connection_id=hes_connection_id,
                limit=limit,
            ),
        )

    async def list_commands_by_batch_and_accounts(
        self,
        batch_id: str,
        account_numbers: Sequence[str],
    ) -> tuple[DeviceCommand, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).list_commands_by_batch_and_accounts(
                batch_id, account_numbers
            ),
        )

    async def count_commands_by_status(self, batch_id: str) -> Mapping[DeviceCommandStatus, int]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).count_commands_by_status(batch_id),
        )

    async def list_active_commands_by_account(
        self, account_number: str
    ) -> tuple[DeviceCommand, ...]:
        return await run_db_read(
            self._db,
            lambda s: SqlAlchemyDeviceCommandRepository(s).list_active_commands_by_account(
                account_number
            ),
        )


__all__ = [
    "DatabaseProviderBatchManifestRepository",
    "DatabaseProviderConsumerRepository",
    "DatabaseProviderDeviceCommandRepository",
    "DatabaseProviderDisconnectPolicyRepository",
    "DatabaseProviderExtractionJobRepository",
    "DatabaseProviderGridTopologyRepository",
    "DatabaseProviderMeterAssetRepository",
    "DatabaseProviderMeterEventRepository",
    "DatabaseProviderMeterHesBindingRepository",
    "DatabaseProviderPremiseRepository",
    "DatabaseProviderServiceOrderRepository",
    "DatabaseProviderServicePointRepository",
    "DatabaseProviderWorkOrderRepository",
]
