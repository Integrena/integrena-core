"""Read-only CQRS query repository serving Energy Operations Cockpit paginated & search views."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from sqlalchemy import ColumnElement, SQLColumnExpression, desc, exists, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from audit import RawEventAudit
from audit.adapters import raw_event_audit_to_domain
from audit.models import RawEventAuditRecord
from connections.models import SyncRunRecord
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
)
from delivery_ledger.adapters import delivery_ledger_to_domain
from delivery_ledger.models import DeliveryLedgerRecord
from energy_canonical import (
    BatchManifest,
    BatchStatus,
    Consumer,
    DeliverySourceRefType,
    DeviceCommand,
    DeviceCommandBatch,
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
    OrphanCheckSummary,
    Premise,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)
from energy_store.models import (
    BatchManifestRecord,
    ConsumerRecord,
    DeviceCommandBatchRecord,
    DeviceCommandRecord,
    ExtractionJobRecord,
    ExtractionSliceRecord,
    GridTopologyRecord,
    MeterAssetRecord,
    MeterEventRecord,
    MeterHesBindingRecord,
    PremiseRecord,
    ServiceOrderRecord,
    ServicePointRecord,
    WorkOrderRecord,
)
from energy_store.repositories._validation import validate_aware_utc
from energy_store.repositories.batch_manifest_repository import batch_manifest_to_domain
from energy_store.repositories.device_command_repository import (
    device_command_batch_to_domain,
    device_command_to_domain,
)
from energy_store.repositories.extraction_job_repository import (
    extraction_job_to_domain,
    extraction_slice_to_domain,
)
from energy_store.repositories.master_data_repositories import (
    consumer_to_domain,
    grid_topology_to_domain,
    meter_hes_binding_to_domain,
    premise_to_domain,
    service_point_to_domain,
)
from energy_store.repositories.meter_asset_repository import meter_asset_to_domain
from energy_store.repositories.meter_event_repository import meter_event_to_domain
from energy_store.repositories.transactional_repositories import (
    service_order_to_domain,
    work_order_to_domain,
)

_SERIAL_CHUNK_SIZE = 5000


def _validate_pagination(limit: int, offset: int = 0) -> tuple[int, int]:
    if isinstance(limit, bool) or limit <= 0 or limit > 500:
        raise ValueError("limit must be an int between 1 and 500")
    if isinstance(offset, bool) or offset < 0:
        raise ValueError("offset must be a non-negative int")
    return (limit, offset)


def _require_aware_utc(ts: datetime | None, *, field_name: str) -> datetime | None:
    if ts is None:
        return None
    err = validate_aware_utc(ts, field_name=field_name)
    if err is not None:
        raise ValueError(err.message)
    return ts


def _build_device_command_predicates(
    *,
    query: str | None = None,
    status: str | None = None,
    hes_vendor: str | None = None,
    batch_id: str | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if query and query.strip():
        pat = _escape_ilike(query.strip())
        predicates.append(
            or_(
                DeviceCommandRecord.id.ilike(pat, escape="\\"),
                DeviceCommandRecord.external_command_id.ilike(pat, escape="\\"),
                DeviceCommandRecord.meter_serial.ilike(pat, escape="\\"),
                DeviceCommandRecord.account_number.ilike(pat, escape="\\"),
                DeviceCommandRecord.hes_command_id.ilike(pat, escape="\\"),
                DeviceCommandRecord.batch_id.ilike(pat, escape="\\"),
            )
        )
    if status and status.strip():
        predicates.append(DeviceCommandRecord.status == status.strip().upper())
    if hes_vendor and hes_vendor.strip():
        predicates.append(DeviceCommandRecord.hes_vendor == hes_vendor.strip().lower())
    if batch_id and batch_id.strip():
        predicates.append(DeviceCommandRecord.batch_id == batch_id.strip())
    return predicates


def _build_silver_batch_predicates(
    *,
    hes_vendor: str | None,
    batch_id: str | None,
    source_connection_id: str | None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = [BatchManifestRecord.silver_uri.is_not(None)]
    if hes_vendor and hes_vendor.strip():
        predicates.append(func.lower(BatchManifestRecord.hes_vendor) == hes_vendor.strip().lower())
    if batch_id and batch_id.strip():
        predicates.append(BatchManifestRecord.id == batch_id.strip())
    if source_connection_id and source_connection_id.strip():
        predicates.append(BatchManifestRecord.source_connection_id == source_connection_id.strip())
    return predicates


def _build_batch_predicates(
    *,
    status: BatchStatus | str | None = None,
    hes_vendor: str | None = None,
    correlation_id: str | None = None,
    from_utc: datetime | None = None,
    to_utc: datetime | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if status is not None:
        status_val = status.value if isinstance(status, BatchStatus) else status.strip().upper()
        if status_val:
            predicates.append(BatchManifestRecord.status == status_val)
    if hes_vendor and hes_vendor.strip():
        predicates.append(func.lower(BatchManifestRecord.hes_vendor) == hes_vendor.strip().lower())
    if correlation_id and correlation_id.strip():
        predicates.append(BatchManifestRecord.correlation_id == correlation_id.strip())
    safe_from = _require_aware_utc(from_utc, field_name="from_utc")
    safe_to = _require_aware_utc(to_utc, field_name="to_utc")
    if safe_from is not None:
        predicates.append(BatchManifestRecord.received_at_utc >= safe_from)
    if safe_to is not None:
        predicates.append(BatchManifestRecord.received_at_utc <= safe_to)
    return predicates


def _build_extraction_predicates(
    *,
    status: ExtractionJobStatus | str | None = None,
    requested_by_system: str | None = None,
    hes_vendor: str | None = None,
    from_utc: datetime | None = None,
    to_utc: datetime | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if status is not None:
        status_val = (
            status.value if isinstance(status, ExtractionJobStatus) else status.strip().upper()
        )
        if status_val:
            predicates.append(ExtractionJobRecord.status == status_val)
    if requested_by_system and requested_by_system.strip():
        predicates.append(
            func.lower(ExtractionJobRecord.requested_by_system)
            == requested_by_system.strip().lower()
        )
    if hes_vendor and hes_vendor.strip():
        predicates.append(
            exists(
                select(ExtractionSliceRecord.id).where(
                    ExtractionSliceRecord.job_id == ExtractionJobRecord.id,
                    func.lower(ExtractionSliceRecord.hes_vendor) == hes_vendor.strip().lower(),
                )
            )
        )
    safe_from = _require_aware_utc(from_utc, field_name="from_utc")
    safe_to = _require_aware_utc(to_utc, field_name="to_utc")
    if safe_from is not None:
        predicates.append(ExtractionJobRecord.created_at_utc >= safe_from)
    if safe_to is not None:
        predicates.append(ExtractionJobRecord.created_at_utc <= safe_to)
    return predicates


def _escape_ilike(raw: str) -> str:
    """Escape PostgreSQL ILIKE wildcard metacharacters (\\, %, _) for literal substring matching."""
    escaped = raw.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


def _build_meter_asset_predicates(
    *,
    query: str | None,
    hes_vendor: str | None,
    status: str | None,
    source_connection_id: str | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = [MeterAssetRecord.is_current.is_(True)]
    if source_connection_id and source_connection_id.strip():
        predicates.append(MeterAssetRecord.source_connection_id == source_connection_id.strip())
    if hes_vendor and hes_vendor.strip():
        predicates.append(
            exists(
                select(MeterHesBindingRecord.id).where(
                    MeterHesBindingRecord.meter_serial == MeterAssetRecord.meter_serial,
                    MeterHesBindingRecord.hes_vendor == hes_vendor.strip().lower(),
                )
            )
        )
    if status and status.strip():
        predicates.append(MeterAssetRecord.lifecycle_status == status.strip().upper())
    if query and query.strip():
        pattern = _escape_ilike(query.strip())
        predicates.append(
            or_(
                MeterAssetRecord.id.ilike(pattern, escape="\\"),
                MeterAssetRecord.meter_serial.ilike(pattern, escape="\\"),
                MeterAssetRecord.service_point_code.ilike(pattern, escape="\\"),
            )
        )
    return predicates


def _build_service_order_predicates(
    *,
    query: str | None,
    status: str | None,
    source_connection_id: str | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if source_connection_id and source_connection_id.strip():
        predicates.append(ServiceOrderRecord.source_connection_id == source_connection_id.strip())
    if status and status.strip():
        predicates.append(ServiceOrderRecord.status == status.strip().upper())
    if query and query.strip():
        pattern = _escape_ilike(query.strip())
        predicates.append(
            or_(
                ServiceOrderRecord.id.ilike(pattern, escape="\\"),
                ServiceOrderRecord.external_order_id.ilike(pattern, escape="\\"),
                ServiceOrderRecord.service_point_id.ilike(pattern, escape="\\"),
                ServiceOrderRecord.meter_serial.ilike(pattern, escape="\\"),
                ServiceOrderRecord.correlation_id.ilike(pattern, escape="\\"),
            )
        )
    return predicates


def _build_work_order_predicates(
    *,
    query: str | None,
    status: str | None,
    source_connection_id: str | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if source_connection_id and source_connection_id.strip():
        predicates.append(WorkOrderRecord.source_connection_id == source_connection_id.strip())
    if status and status.strip():
        predicates.append(WorkOrderRecord.status == status.strip().upper())
    if query and query.strip():
        pattern = _escape_ilike(query.strip())
        predicates.append(
            or_(
                WorkOrderRecord.id.ilike(pattern, escape="\\"),
                WorkOrderRecord.external_work_order_id.ilike(pattern, escape="\\"),
                WorkOrderRecord.service_point_id.ilike(pattern, escape="\\"),
                WorkOrderRecord.meter_serial.ilike(pattern, escape="\\"),
                WorkOrderRecord.correlation_id.ilike(pattern, escape="\\"),
            )
        )
    return predicates


def _build_consumer_predicates(
    *,
    query: str | None,
    status: str | None,
    source_connection_id: str | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if source_connection_id and source_connection_id.strip():
        predicates.append(ConsumerRecord.source_connection_id == source_connection_id.strip())
    if status and status.strip():
        predicates.append(ConsumerRecord.lifecycle_status == status.strip().upper())
    if query and query.strip():
        pattern = _escape_ilike(query.strip())
        predicates.append(
            or_(
                ConsumerRecord.id.ilike(pattern, escape="\\"),
                ConsumerRecord.account_number.ilike(pattern, escape="\\"),
                ConsumerRecord.billing_cycle.ilike(pattern, escape="\\"),
                ConsumerRecord.consumer_type.ilike(pattern, escape="\\"),
            )
        )
    return predicates


def _build_premise_predicates(
    *,
    query: str | None,
    source_connection_id: str | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if source_connection_id and source_connection_id.strip():
        predicates.append(PremiseRecord.source_connection_id == source_connection_id.strip())
    if query and query.strip():
        pattern = _escape_ilike(query.strip())
        predicates.append(
            or_(
                PremiseRecord.id.ilike(pattern, escape="\\"),
                PremiseRecord.premise_code.ilike(pattern, escape="\\"),
                PremiseRecord.city.ilike(pattern, escape="\\"),
                PremiseRecord.state_region.ilike(pattern, escape="\\"),
                PremiseRecord.postal_code.ilike(pattern, escape="\\"),
            )
        )
    return predicates


def _build_service_point_predicates(
    *,
    query: str | None,
    status: str | None,
    source_connection_id: str | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if source_connection_id and source_connection_id.strip():
        predicates.append(ServicePointRecord.source_connection_id == source_connection_id.strip())
    if status and status.strip():
        predicates.append(ServicePointRecord.lifecycle_status == status.strip().upper())
    if query and query.strip():
        pattern = _escape_ilike(query.strip())
        predicates.append(
            or_(
                ServicePointRecord.id.ilike(pattern, escape="\\"),
                ServicePointRecord.service_point_code.ilike(pattern, escape="\\"),
                ServicePointRecord.premise_code.ilike(pattern, escape="\\"),
                ServicePointRecord.account_number.ilike(pattern, escape="\\"),
            )
        )
    return predicates


def _build_meter_hes_binding_predicates(
    *,
    query: str | None,
    hes_vendor: str | None,
    source_connection_id: str | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if source_connection_id and source_connection_id.strip():
        predicates.append(
            MeterHesBindingRecord.source_connection_id == source_connection_id.strip()
        )
    if hes_vendor and hes_vendor.strip():
        predicates.append(MeterHesBindingRecord.hes_vendor == hes_vendor.strip().lower())
    if query and query.strip():
        pattern = _escape_ilike(query.strip())
        predicates.append(
            or_(
                MeterHesBindingRecord.id.ilike(pattern, escape="\\"),
                MeterHesBindingRecord.meter_serial.ilike(pattern, escape="\\"),
                MeterHesBindingRecord.hes_vendor.ilike(pattern, escape="\\"),
                MeterHesBindingRecord.hes_endpoint_key.ilike(pattern, escape="\\"),
                MeterHesBindingRecord.hes_device_id.ilike(pattern, escape="\\"),
            )
        )
    return predicates


def _build_grid_topology_predicates(
    *,
    query: str | None,
    source_connection_id: str | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if source_connection_id and source_connection_id.strip():
        predicates.append(GridTopologyRecord.source_connection_id == source_connection_id.strip())
    if query and query.strip():
        pattern = _escape_ilike(query.strip())
        predicates.append(
            or_(
                GridTopologyRecord.id.ilike(pattern, escape="\\"),
                GridTopologyRecord.service_point_code.ilike(pattern, escape="\\"),
                GridTopologyRecord.substation_id.ilike(pattern, escape="\\"),
                GridTopologyRecord.feeder_id.ilike(pattern, escape="\\"),
                GridTopologyRecord.transformer_id.ilike(pattern, escape="\\"),
            )
        )
    return predicates


def _build_delivery_predicates(
    *,
    target_system: str | None = None,
    status: DeliveryStatus | str | None = None,
    correlation_id: str | None = None,
    external_ack_id: str | None = None,
    from_utc: datetime | None = None,
    to_utc: datetime | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if target_system and target_system.strip():
        predicates.append(
            func.lower(DeliveryLedgerRecord.target_system) == target_system.strip().lower()
        )
    if status is not None:
        status_val = status.value if isinstance(status, DeliveryStatus) else status.strip().upper()
        if status_val:
            predicates.append(DeliveryLedgerRecord.status == status_val)
    if correlation_id and correlation_id.strip():
        predicates.append(DeliveryLedgerRecord.correlation_id == correlation_id.strip())
    if external_ack_id and external_ack_id.strip():
        predicates.append(DeliveryLedgerRecord.external_ack_id == external_ack_id.strip())
    safe_from = _require_aware_utc(from_utc, field_name="from_utc")
    safe_to = _require_aware_utc(to_utc, field_name="to_utc")
    if safe_from is not None:
        predicates.append(DeliveryLedgerRecord.created_at_utc >= safe_from)
    if safe_to is not None:
        predicates.append(DeliveryLedgerRecord.created_at_utc <= safe_to)
    return predicates


def _build_meter_event_predicates(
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
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if query and query.strip():
        pattern = _escape_ilike(query.strip())
        predicates.append(
            or_(
                MeterEventRecord.id.ilike(pattern, escape="\\"),
                MeterEventRecord.external_event_id.ilike(pattern, escape="\\"),
                MeterEventRecord.meter_serial.ilike(pattern, escape="\\"),
                MeterEventRecord.event_category.ilike(pattern, escape="\\"),
                MeterEventRecord.event_type_code.ilike(pattern, escape="\\"),
                MeterEventRecord.severity.ilike(pattern, escape="\\"),
                MeterEventRecord.status.ilike(pattern, escape="\\"),
                MeterEventRecord.feeder_id.ilike(pattern, escape="\\"),
                MeterEventRecord.transformer_id.ilike(pattern, escape="\\"),
                MeterEventRecord.service_point_id.ilike(pattern, escape="\\"),
                MeterEventRecord.hes_vendor.ilike(pattern, escape="\\"),
            )
        )
    if event_category is not None:
        cat_val = (
            event_category.value
            if isinstance(event_category, MeterEventCategory)
            else event_category.strip().upper()
        )
        if cat_val:
            predicates.append(MeterEventRecord.event_category == cat_val)
    if severity is not None:
        sev_val = (
            severity.value if isinstance(severity, MeterEventSeverity) else severity.strip().upper()
        )
        if sev_val:
            predicates.append(MeterEventRecord.severity == sev_val)
    if status is not None:
        status_val = (
            status.value if isinstance(status, MeterEventStatus) else status.strip().upper()
        )
        if status_val:
            predicates.append(MeterEventRecord.status == status_val)
    if hes_vendor and hes_vendor.strip():
        predicates.append(MeterEventRecord.hes_vendor == hes_vendor.strip().lower())
    if feeder_id and feeder_id.strip():
        predicates.append(MeterEventRecord.feeder_id == feeder_id.strip())
    if transformer_id and transformer_id.strip():
        predicates.append(MeterEventRecord.transformer_id == transformer_id.strip())
    if meter_serial and meter_serial.strip():
        predicates.append(MeterEventRecord.meter_serial == meter_serial.strip())
    safe_from = _require_aware_utc(from_utc, field_name="from_utc")
    safe_to = _require_aware_utc(to_utc, field_name="to_utc")
    if safe_from is not None:
        predicates.append(MeterEventRecord.detected_at_utc >= safe_from)
    if safe_to is not None:
        predicates.append(MeterEventRecord.detected_at_utc <= safe_to)
    return predicates


class SqlAlchemyOpsReadRepository:
    """Read-only SQLAlchemy query repository for Energy Operations Cockpit views."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_24h_health_metrics(self, *, since_utc: datetime) -> OpsHealthMetricsSnapshot:
        err = validate_aware_utc(since_utc, field_name="since_utc")
        if err is not None:
            raise ValueError(err.message)
        safe_since = since_utc

        batch_stmt = select(
            func.coalesce(func.sum(BatchManifestRecord.raw_row_count), 0),
            func.coalesce(func.sum(BatchManifestRecord.valid_row_count), 0),
            func.coalesce(func.sum(BatchManifestRecord.quarantined_row_count), 0),
            func.coalesce(func.sum(BatchManifestRecord.duplicate_row_count), 0),
        ).where(BatchManifestRecord.received_at_utc >= safe_since)
        raw_rows, valid_rows, quarantined_rows, duplicate_rows = (
            await self._session.execute(batch_stmt)
        ).one()

        active_jobs_stmt = select(func.count(ExtractionJobRecord.id)).where(
            ExtractionJobRecord.status == ExtractionJobStatus.RUNNING.value
        )
        active_jobs = int((await self._session.execute(active_jobs_stmt)).scalar_one())

        # Indexed scan over active (non-RESOLVED) meter_events using PostgreSQL FILTER aggregates.
        active_statuses = (
            MeterEventStatus.OPEN.value,
            MeterEventStatus.ESCALATING.value,
            MeterEventStatus.ESCALATED.value,
        )
        open_statuses = (MeterEventStatus.OPEN.value, MeterEventStatus.ESCALATING.value)
        events_stmt = select(
            func.count(MeterEventRecord.id).filter(MeterEventRecord.status.in_(open_statuses)),
            func.count(MeterEventRecord.id).filter(
                MeterEventRecord.status == MeterEventStatus.ESCALATED.value
            ),
            func.count(MeterEventRecord.id).filter(
                MeterEventRecord.status.in_(open_statuses),
                MeterEventRecord.event_category == MeterEventCategory.OUTAGE.value,
            ),
        ).where(MeterEventRecord.status.in_(active_statuses))
        open_events_raw, escalated_events_raw, open_outages_raw = (
            await self._session.execute(events_stmt)
        ).one()

        outage_24h_stmt = select(
            func.count(MeterEventRecord.id).filter(MeterEventRecord.detected_at_utc >= safe_since),
            func.count(MeterEventRecord.id).filter(MeterEventRecord.escalated_at_utc >= safe_since),
        ).where(
            MeterEventRecord.event_category == MeterEventCategory.OUTAGE.value,
            or_(
                MeterEventRecord.detected_at_utc >= safe_since,
                MeterEventRecord.escalated_at_utc >= safe_since,
            ),
        )
        outages_24h_raw, escalated_outages_24h_raw = (
            await self._session.execute(outage_24h_stmt)
        ).one()

        failed_deliv_stmt = select(func.count(DeliveryLedgerRecord.id)).where(
            DeliveryLedgerRecord.status == DeliveryStatus.FAILED.value,
            DeliveryLedgerRecord.created_at_utc >= safe_since,
        )
        failed_deliv = int((await self._session.execute(failed_deliv_stmt)).scalar_one())

        return OpsHealthMetricsSnapshot(
            raw_rows_24h=int(raw_rows),
            valid_rows_24h=int(valid_rows),
            quarantined_rows_24h=int(quarantined_rows),
            duplicate_rows_24h=int(duplicate_rows),
            active_extraction_jobs=active_jobs,
            open_meter_events=int(open_events_raw),
            escalated_meter_events=int(escalated_events_raw),
            failed_deliveries_24h=failed_deliv,
            open_outage_events=int(open_outages_raw),
            escalated_outage_events_24h=int(escalated_outages_24h_raw),
            outage_events_24h=int(outages_24h_raw),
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
    ) -> tuple[BatchManifest, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_batch_predicates(
            status=status,
            hes_vendor=hes_vendor,
            correlation_id=correlation_id,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = (
            select(BatchManifestRecord)
            .where(*predicates)
            .order_by(desc(BatchManifestRecord.received_at_utc), desc(BatchManifestRecord.id))
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(batch_manifest_to_domain(r) for r in rows)

    async def count_batches(
        self,
        *,
        status: BatchStatus | str | None = None,
        hes_vendor: str | None = None,
        correlation_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
    ) -> int:
        predicates = _build_batch_predicates(
            status=status,
            hes_vendor=hes_vendor,
            correlation_id=correlation_id,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = select(func.count(BatchManifestRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def sum_silver_interval_rows(self) -> int:
        """Return total normalized interval row count across all Silver Parquet batches."""
        stmt = select(func.coalesce(func.sum(BatchManifestRecord.valid_row_count), 0)).where(
            BatchManifestRecord.silver_uri.is_not(None)
        )
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_entity_catalog_counts(self) -> dict[str, int]:
        """Return exact row counts for all canonical Data Explorer entities in one SQL round-trip."""
        stmt = select(
            select(func.count(ConsumerRecord.id)).scalar_subquery().label("consumers"),
            select(func.count(PremiseRecord.id)).scalar_subquery().label("premises"),
            select(func.count(ServicePointRecord.id)).scalar_subquery().label("service_points"),
            select(func.count(MeterAssetRecord.id)).scalar_subquery().label("meter_assets"),
            select(func.count(MeterHesBindingRecord.id))
            .scalar_subquery()
            .label("meter_hes_bindings"),
            select(func.count(GridTopologyRecord.id)).scalar_subquery().label("grid_topology"),
            select(func.count(ServiceOrderRecord.id)).scalar_subquery().label("service_orders"),
            select(func.count(WorkOrderRecord.id)).scalar_subquery().label("work_orders"),
            select(func.count(MeterEventRecord.id)).scalar_subquery().label("meter_events"),
            select(func.count(DeviceCommandRecord.id)).scalar_subquery().label("device_commands"),
            select(func.coalesce(func.sum(BatchManifestRecord.valid_row_count), 0))
            .where(BatchManifestRecord.silver_uri.is_not(None))
            .scalar_subquery()
            .label("interval_readings"),
        )
        row = (await self._session.execute(stmt)).mappings().one()
        return {str(key): int(val) for key, val in row.items()}

    async def list_silver_batches(
        self,
        *,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 500,
        offset: int = 0,
    ) -> tuple[BatchManifest, ...]:
        """Return Silver-materialized BatchManifests ordered newest-first."""
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_silver_batch_predicates(
            hes_vendor=hes_vendor,
            batch_id=batch_id,
            source_connection_id=source_connection_id,
        )
        stmt = (
            select(BatchManifestRecord)
            .where(*predicates)
            .order_by(desc(BatchManifestRecord.received_at_utc), desc(BatchManifestRecord.id))
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(batch_manifest_to_domain(r) for r in rows)

    async def count_silver_batches(
        self,
        *,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        source_connection_id: str | None = None,
    ) -> int:
        predicates = _build_silver_batch_predicates(
            hes_vendor=hes_vendor,
            batch_id=batch_id,
            source_connection_id=source_connection_id,
        )
        stmt = select(func.count(BatchManifestRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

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
    ) -> tuple[ExtractionJob, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_extraction_predicates(
            status=status,
            requested_by_system=requested_by_system,
            hes_vendor=hes_vendor,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = (
            select(ExtractionJobRecord)
            .where(*predicates)
            .order_by(desc(ExtractionJobRecord.created_at_utc), desc(ExtractionJobRecord.id))
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(extraction_job_to_domain(r) for r in rows)

    async def count_extraction_jobs(
        self,
        *,
        status: ExtractionJobStatus | str | None = None,
        requested_by_system: str | None = None,
        hes_vendor: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
    ) -> int:
        predicates = _build_extraction_predicates(
            status=status,
            requested_by_system=requested_by_system,
            hes_vendor=hes_vendor,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = select(func.count(ExtractionJobRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_extraction_slice_by_id(self, slice_id: str) -> ExtractionSlice | None:
        record = await self._session.get(ExtractionSliceRecord, slice_id)
        return None if record is None else extraction_slice_to_domain(record)

    async def get_delivery_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        record = await self._session.get(DeliveryLedgerRecord, delivery_id)
        return None if record is None else delivery_ledger_to_domain(record)

    async def list_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[DeliveryLedgerEntry, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_delivery_predicates(
            target_system=target_system,
            status=status,
            correlation_id=correlation_id,
            external_ack_id=external_ack_id,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = (
            select(DeliveryLedgerRecord)
            .where(*predicates)
            .order_by(desc(DeliveryLedgerRecord.created_at_utc), desc(DeliveryLedgerRecord.id))
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(delivery_ledger_to_domain(r) for r in rows)

    async def count_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
    ) -> int:
        predicates = _build_delivery_predicates(
            target_system=target_system,
            status=status,
            correlation_id=correlation_id,
            external_ack_id=external_ack_id,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = select(func.count(DeliveryLedgerRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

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
    ) -> tuple[MeterEvent, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_meter_event_predicates(
            query=query,
            event_category=event_category,
            severity=severity,
            status=status,
            hes_vendor=hes_vendor,
            feeder_id=feeder_id,
            transformer_id=transformer_id,
            meter_serial=meter_serial,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = (
            select(MeterEventRecord)
            .where(*predicates)
            .order_by(desc(MeterEventRecord.detected_at_utc), desc(MeterEventRecord.id))
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(meter_event_to_domain(r) for r in rows)

    async def count_meter_events(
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
    ) -> int:
        predicates = _build_meter_event_predicates(
            query=query,
            event_category=event_category,
            severity=severity,
            status=status,
            hes_vendor=hes_vendor,
            feeder_id=feeder_id,
            transformer_id=transformer_id,
            meter_serial=meter_serial,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = select(func.count(MeterEventRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_meter_event_by_id_or_external(self, query: str) -> MeterEvent | None:
        clean = query.strip()
        if not clean:
            return None
        by_pk = await self._session.get(MeterEventRecord, clean)
        if by_pk is not None:
            return meter_event_to_domain(by_pk)
        stmt = (
            select(MeterEventRecord)
            .where(MeterEventRecord.external_event_id == clean)
            .order_by(desc(MeterEventRecord.detected_at_utc), desc(MeterEventRecord.id))
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return meter_event_to_domain(row) if row is not None else None

    async def get_raw_event_by_correlation_id(self, correlation_id: str) -> RawEventAudit | None:
        clean = correlation_id.strip()
        if not clean:
            return None
        stmt = (
            select(RawEventAuditRecord)
            .where(RawEventAuditRecord.correlation_id == clean)
            .order_by(desc(RawEventAuditRecord.received_at_utc), desc(RawEventAuditRecord.id))
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return raw_event_audit_to_domain(row) if row is not None else None

    async def find_deliveries_matching_queries(
        self, queries: Sequence[str], *, limit: int = 100
    ) -> tuple[DeliveryLedgerEntry, ...]:
        safe_limit, _ = _validate_pagination(limit, 0)
        cleaned = sorted({q.strip() for q in queries if q and q.strip()})
        if not cleaned:
            return ()
        stmt = (
            select(DeliveryLedgerRecord)
            .where(
                or_(
                    DeliveryLedgerRecord.id.in_(cleaned),
                    DeliveryLedgerRecord.correlation_id.in_(cleaned),
                    DeliveryLedgerRecord.source_ref_id.in_(cleaned),
                    DeliveryLedgerRecord.external_ack_id.in_(cleaned),
                )
            )
            .order_by(desc(DeliveryLedgerRecord.created_at_utc), desc(DeliveryLedgerRecord.id))
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(delivery_ledger_to_domain(r) for r in rows)

    async def find_deliveries_matching_query(
        self, query: str, *, limit: int = 25
    ) -> tuple[DeliveryLedgerEntry, ...]:
        safe_limit, _ = _validate_pagination(limit, 0)
        clean = query.strip()
        if not clean:
            return ()
        stmt = (
            select(DeliveryLedgerRecord)
            .where(
                or_(
                    DeliveryLedgerRecord.id == clean,
                    DeliveryLedgerRecord.correlation_id == clean,
                    DeliveryLedgerRecord.source_ref_id == clean,
                    DeliveryLedgerRecord.external_ack_id == clean,
                )
            )
            .order_by(desc(DeliveryLedgerRecord.created_at_utc))
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(delivery_ledger_to_domain(r) for r in rows)

    async def find_meter_assets_by_service_point(
        self, service_point_code: str, *, limit: int = 10
    ) -> tuple[MeterAsset, ...]:
        safe_limit, _ = _validate_pagination(limit, 0)
        clean = service_point_code.strip()
        if not clean:
            return ()
        stmt = (
            select(MeterAssetRecord)
            .where(
                MeterAssetRecord.service_point_code == clean,
                MeterAssetRecord.is_current.is_(True),
            )
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(meter_asset_to_domain(r) for r in rows)

    async def find_service_orders_matching(
        self, query: str, *, limit: int = 25
    ) -> tuple[ServiceOrder, ...]:
        safe_limit, _ = _validate_pagination(limit, 0)
        clean = query.strip()
        if not clean:
            return ()
        stmt = (
            select(ServiceOrderRecord)
            .where(
                or_(
                    ServiceOrderRecord.id == clean,
                    ServiceOrderRecord.external_order_id == clean,
                    ServiceOrderRecord.service_point_id == clean,
                    ServiceOrderRecord.meter_serial == clean,
                    ServiceOrderRecord.correlation_id == clean,
                )
            )
            .order_by(desc(ServiceOrderRecord.requested_at_utc))
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(service_order_to_domain(r) for r in rows)

    async def find_work_orders_matching(
        self, query: str, *, limit: int = 25
    ) -> tuple[WorkOrder, ...]:
        safe_limit, _ = _validate_pagination(limit, 0)
        clean = query.strip()
        if not clean:
            return ()
        stmt = (
            select(WorkOrderRecord)
            .where(
                or_(
                    WorkOrderRecord.id == clean,
                    WorkOrderRecord.external_work_order_id == clean,
                    WorkOrderRecord.service_point_id == clean,
                    WorkOrderRecord.meter_serial == clean,
                    WorkOrderRecord.correlation_id == clean,
                )
            )
            .order_by(desc(WorkOrderRecord.created_at_utc))
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(work_order_to_domain(r) for r in rows)

    async def find_meter_event_cluster_deliveries(
        self,
        *,
        event_id: str,
        external_event_id: str,
        limit: int = 25,
    ) -> tuple[DeliveryLedgerEntry, ...]:
        """Locate METER_EVENT_CLUSTER deliveries containing a specific unmapped meter event."""
        safe_limit, _ = _validate_pagination(limit, 0)
        clean_id = event_id.strip()
        clean_ext = external_event_id.strip()
        if not clean_id and not clean_ext:
            return ()
        containment_checks: list[ColumnElement[bool]] = []
        if clean_id:
            containment_checks.append(
                DeliveryLedgerRecord.request_payload_json.contains(
                    {"outages": [{"outageId": clean_id}]}
                )
            )
        if clean_ext:
            containment_checks.append(
                DeliveryLedgerRecord.request_payload_json.contains(
                    {"outages": [{"externalOutageId": clean_ext}]}
                )
            )
        stmt = (
            select(DeliveryLedgerRecord)
            .where(
                DeliveryLedgerRecord.source_ref_type
                == DeliverySourceRefType.METER_EVENT_CLUSTER.value,
                DeliveryLedgerRecord.request_payload_json.is_not(None),
                or_(*containment_checks),
            )
            .order_by(desc(DeliveryLedgerRecord.created_at_utc), desc(DeliveryLedgerRecord.id))
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(delivery_ledger_to_domain(r) for r in rows)

    async def find_meter_events_matching(
        self, query: str, *, limit: int = 25
    ) -> tuple[MeterEvent, ...]:
        safe_limit, _ = _validate_pagination(limit, 0)
        clean = query.strip()
        if not clean:
            return ()
        stmt = (
            select(MeterEventRecord)
            .where(
                or_(
                    MeterEventRecord.id == clean,
                    MeterEventRecord.external_event_id == clean,
                    MeterEventRecord.service_point_id == clean,
                    MeterEventRecord.meter_serial == clean,
                    MeterEventRecord.feeder_id == clean,
                    MeterEventRecord.transformer_id == clean,
                    MeterEventRecord.escalation_group_workflow_id == clean,
                )
            )
            .order_by(desc(MeterEventRecord.detected_at_utc), desc(MeterEventRecord.id))
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(meter_event_to_domain(r) for r in rows)

    async def list_meter_assets(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[MeterAsset, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_meter_asset_predicates(
            query=query,
            hes_vendor=hes_vendor,
            status=status,
            source_connection_id=source_connection_id,
        )
        stmt = (
            select(MeterAssetRecord)
            .where(*predicates)
            .order_by(
                desc(MeterAssetRecord.effective_from_utc), MeterAssetRecord.meter_serial.asc()
            )
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(meter_asset_to_domain(r) for r in rows)

    async def count_meter_assets(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
    ) -> int:
        predicates = _build_meter_asset_predicates(
            query=query,
            hes_vendor=hes_vendor,
            status=status,
            source_connection_id=source_connection_id,
        )
        stmt = select(func.count(MeterAssetRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_meter_asset_by_id_or_serial(self, identifier: str) -> MeterAsset | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(MeterAssetRecord)
            .where(
                or_(
                    MeterAssetRecord.id == clean,
                    MeterAssetRecord.meter_serial == clean,
                )
            )
            .order_by(desc(MeterAssetRecord.is_current), desc(MeterAssetRecord.effective_from_utc))
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else meter_asset_to_domain(row)

    async def list_service_orders(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[ServiceOrder, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_service_order_predicates(
            query=query,
            status=status,
            source_connection_id=source_connection_id,
        )
        stmt = (
            select(ServiceOrderRecord)
            .where(*predicates)
            .order_by(desc(ServiceOrderRecord.requested_at_utc), desc(ServiceOrderRecord.id))
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(service_order_to_domain(r) for r in rows)

    async def count_service_orders(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
    ) -> int:
        predicates = _build_service_order_predicates(
            query=query,
            status=status,
            source_connection_id=source_connection_id,
        )
        stmt = select(func.count(ServiceOrderRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_service_order_by_id_or_external(self, identifier: str) -> ServiceOrder | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(ServiceOrderRecord)
            .where(
                or_(
                    ServiceOrderRecord.id == clean,
                    ServiceOrderRecord.external_order_id == clean,
                )
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else service_order_to_domain(row)

    async def list_work_orders(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[WorkOrder, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_work_order_predicates(
            query=query,
            status=status,
            source_connection_id=source_connection_id,
        )
        stmt = (
            select(WorkOrderRecord)
            .where(*predicates)
            .order_by(desc(WorkOrderRecord.created_at_utc), desc(WorkOrderRecord.id))
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(work_order_to_domain(r) for r in rows)

    async def count_work_orders(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
    ) -> int:
        predicates = _build_work_order_predicates(
            query=query,
            status=status,
            source_connection_id=source_connection_id,
        )
        stmt = select(func.count(WorkOrderRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_work_order_by_id_or_external(self, identifier: str) -> WorkOrder | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(WorkOrderRecord)
            .where(
                or_(
                    WorkOrderRecord.id == clean,
                    WorkOrderRecord.external_work_order_id == clean,
                )
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else work_order_to_domain(row)

    # --- IEC 61968 CIM Master Data Queries & Orphan Integrity Checks ------------------------

    async def list_consumers(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[Consumer, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_consumer_predicates(
            query=query, status=status, source_connection_id=source_connection_id
        )
        stmt = (
            select(ConsumerRecord)
            .where(*predicates)
            .order_by(desc(ConsumerRecord.updated_at_utc), ConsumerRecord.account_number.asc())
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(consumer_to_domain(r) for r in rows)

    async def count_consumers(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
    ) -> int:
        predicates = _build_consumer_predicates(
            query=query, status=status, source_connection_id=source_connection_id
        )
        stmt = select(func.count(ConsumerRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_consumer_by_id_or_account(self, identifier: str) -> Consumer | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(ConsumerRecord)
            .where(
                or_(
                    ConsumerRecord.id == clean,
                    ConsumerRecord.account_number == clean,
                )
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else consumer_to_domain(row)

    async def list_premises(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[Premise, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_premise_predicates(
            query=query, source_connection_id=source_connection_id
        )
        stmt = (
            select(PremiseRecord)
            .where(*predicates)
            .order_by(desc(PremiseRecord.updated_at_utc), PremiseRecord.premise_code.asc())
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(premise_to_domain(r) for r in rows)

    async def count_premises(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
    ) -> int:
        predicates = _build_premise_predicates(
            query=query, source_connection_id=source_connection_id
        )
        stmt = select(func.count(PremiseRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_premise_by_id_or_code(self, identifier: str) -> Premise | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(PremiseRecord)
            .where(
                or_(
                    PremiseRecord.id == clean,
                    PremiseRecord.premise_code == clean,
                )
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else premise_to_domain(row)

    async def list_service_points(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[ServicePoint, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_service_point_predicates(
            query=query, status=status, source_connection_id=source_connection_id
        )
        stmt = (
            select(ServicePointRecord)
            .where(*predicates)
            .order_by(
                desc(ServicePointRecord.updated_at_utc),
                ServicePointRecord.service_point_code.asc(),
            )
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(service_point_to_domain(r) for r in rows)

    async def count_service_points(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
    ) -> int:
        predicates = _build_service_point_predicates(
            query=query, status=status, source_connection_id=source_connection_id
        )
        stmt = select(func.count(ServicePointRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_service_point_by_id_or_code(self, identifier: str) -> ServicePoint | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(ServicePointRecord)
            .where(
                or_(
                    ServicePointRecord.id == clean,
                    ServicePointRecord.service_point_code == clean,
                )
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else service_point_to_domain(row)

    async def list_meter_hes_bindings(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[MeterHesBinding, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_meter_hes_binding_predicates(
            query=query, hes_vendor=hes_vendor, source_connection_id=source_connection_id
        )
        stmt = (
            select(MeterHesBindingRecord)
            .where(*predicates)
            .order_by(
                desc(MeterHesBindingRecord.updated_at_utc),
                MeterHesBindingRecord.meter_serial.asc(),
            )
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(meter_hes_binding_to_domain(r) for r in rows)

    async def count_meter_hes_bindings(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        source_connection_id: str | None = None,
    ) -> int:
        predicates = _build_meter_hes_binding_predicates(
            query=query, hes_vendor=hes_vendor, source_connection_id=source_connection_id
        )
        stmt = select(func.count(MeterHesBindingRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_meter_hes_binding_by_id_or_serial(
        self, identifier: str
    ) -> MeterHesBinding | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(MeterHesBindingRecord)
            .where(
                or_(
                    MeterHesBindingRecord.id == clean,
                    MeterHesBindingRecord.meter_serial == clean,
                )
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else meter_hes_binding_to_domain(row)

    async def list_grid_topology(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[GridTopology, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_grid_topology_predicates(
            query=query, source_connection_id=source_connection_id
        )
        stmt = (
            select(GridTopologyRecord)
            .where(*predicates)
            .order_by(
                desc(GridTopologyRecord.updated_at_utc),
                GridTopologyRecord.service_point_code.asc(),
            )
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(grid_topology_to_domain(r) for r in rows)

    async def count_grid_topology(
        self,
        *,
        query: str | None = None,
        source_connection_id: str | None = None,
    ) -> int:
        predicates = _build_grid_topology_predicates(
            query=query, source_connection_id=source_connection_id
        )
        stmt = select(func.count(GridTopologyRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_grid_topology_by_id_or_sp_code(self, identifier: str) -> GridTopology | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(GridTopologyRecord)
            .where(
                or_(
                    GridTopologyRecord.id == clean,
                    GridTopologyRecord.service_point_code == clean,
                )
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else grid_topology_to_domain(row)

    async def get_hes_bindings_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterHesBinding]:
        clean = sorted({s.strip() for s in meter_serials if s.strip()})
        found: dict[str, MeterHesBinding] = {}
        for idx in range(0, len(clean), _SERIAL_CHUNK_SIZE):
            chunk = clean[idx : idx + _SERIAL_CHUNK_SIZE]
            stmt = select(MeterHesBindingRecord).where(
                MeterHesBindingRecord.meter_serial.in_(chunk)
            )
            for row in (await self._session.execute(stmt)).scalars().all():
                found[row.meter_serial] = meter_hes_binding_to_domain(row)
        return found

    async def get_grid_topology_by_sp_codes(
        self, sp_codes: Sequence[str]
    ) -> Mapping[str, GridTopology]:
        clean = sorted({s.strip() for s in sp_codes if s.strip()})
        found: dict[str, GridTopology] = {}
        for idx in range(0, len(clean), _SERIAL_CHUNK_SIZE):
            chunk = clean[idx : idx + _SERIAL_CHUNK_SIZE]
            stmt = select(GridTopologyRecord).where(
                GridTopologyRecord.service_point_code.in_(chunk)
            )
            for row in (await self._session.execute(stmt)).scalars().all():
                found[row.service_point_code] = grid_topology_to_domain(row)
        return found

    async def _run_orphan_check(
        self,
        *,
        check_key: str,
        label: str,
        source_entity_key: str,
        target_entity_key: str,
        key_column: SQLColumnExpression[str],
        missing_predicate: ColumnElement[bool],
    ) -> OrphanCheckSummary:
        # Count key_column explicitly so its table stays anchored in the outer FROM clause
        # and EXISTS(...) predicates correlate against it rather than uncorrelating both tables.
        count_stmt = select(func.count(key_column)).where(missing_predicate)
        orphan_count = int((await self._session.execute(count_stmt)).scalar_one())
        if orphan_count == 0:
            return OrphanCheckSummary(
                check_key=check_key,
                label=label,
                source_entity_key=source_entity_key,
                target_entity_key=target_entity_key,
                orphan_count=0,
                sample_keys=(),
            )
        sample_stmt = (
            select(key_column).where(missing_predicate).order_by(key_column.asc()).limit(25)
        )
        samples = tuple(
            str(val) for val in (await self._session.execute(sample_stmt)).scalars().all() if val
        )
        return OrphanCheckSummary(
            check_key=check_key,
            label=label,
            source_entity_key=source_entity_key,
            target_entity_key=target_entity_key,
            orphan_count=orphan_count,
            sample_keys=samples,
        )

    async def get_sync_run_correlation_id_by_workflow_id(
        self, temporal_workflow_id: str
    ) -> str | None:
        clean = temporal_workflow_id.strip()
        if not clean:
            return None
        stmt = (
            select(SyncRunRecord.correlation_id)
            .where(SyncRunRecord.temporal_workflow_id == clean)
            .limit(1)
        )
        return (await self._session.execute(stmt)).scalar_one_or_none()

    async def get_deliveries_by_ids(
        self, delivery_ids: Sequence[str]
    ) -> tuple[DeliveryLedgerEntry, ...]:
        cleaned = list(dict.fromkeys(d.strip() for d in delivery_ids if d.strip()))
        if not cleaned:
            return ()
        entries: list[DeliveryLedgerEntry] = []
        for offset in range(0, len(cleaned), _SERIAL_CHUNK_SIZE):
            chunk = cleaned[offset : offset + _SERIAL_CHUNK_SIZE]
            stmt = select(DeliveryLedgerRecord).where(DeliveryLedgerRecord.id.in_(chunk))
            rows = (await self._session.execute(stmt)).scalars().all()
            entries.extend(delivery_ledger_to_domain(r) for r in rows)
        entries.sort(key=lambda e: (e.created_at_utc, e.id), reverse=True)
        return tuple(entries)

    async def list_device_commands(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[DeviceCommand, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_device_command_predicates(
            query=query,
            status=status,
            hes_vendor=hes_vendor,
            batch_id=batch_id,
        )
        stmt = (
            select(DeviceCommandRecord)
            .where(*predicates)
            .order_by(
                desc(DeviceCommandRecord.dispatched_at_utc).nulls_last(),
                desc(DeviceCommandRecord.expires_at_utc),
                desc(DeviceCommandRecord.id),
            )
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(device_command_to_domain(r) for r in rows)

    async def count_device_commands(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
    ) -> int:
        predicates = _build_device_command_predicates(
            query=query,
            status=status,
            hes_vendor=hes_vendor,
            batch_id=batch_id,
        )
        stmt = select(func.count(DeviceCommandRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_device_command_by_id_or_external(self, identifier: str) -> DeviceCommand | None:
        clean = identifier.strip()
        if not clean:
            return None
        by_pk = await self._session.get(DeviceCommandRecord, clean)
        if by_pk is not None:
            return device_command_to_domain(by_pk)
        stmt = (
            select(DeviceCommandRecord)
            .where(DeviceCommandRecord.external_command_id == clean)
            .order_by(
                desc(DeviceCommandRecord.dispatched_at_utc).nulls_last(),
                desc(DeviceCommandRecord.expires_at_utc),
                desc(DeviceCommandRecord.id),
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else device_command_to_domain(row)

    async def list_device_command_batches(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[DeviceCommandBatch, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        stmt = select(DeviceCommandBatchRecord)
        if status and status.strip():
            stmt = stmt.where(DeviceCommandBatchRecord.status == status.strip().upper())
        stmt = (
            stmt.order_by(
                desc(DeviceCommandBatchRecord.created_at_utc),
                desc(DeviceCommandBatchRecord.id),
            )
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(device_command_batch_to_domain(r) for r in rows)

    async def count_device_command_batches(self, *, status: str | None = None) -> int:
        stmt = select(func.count(DeviceCommandBatchRecord.id))
        if status and status.strip():
            stmt = stmt.where(DeviceCommandBatchRecord.status == status.strip().upper())
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_device_command_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None:
        clean = batch_id.strip()
        if not clean:
            return None
        row = await self._session.get(DeviceCommandBatchRecord, clean)
        return None if row is None else device_command_batch_to_domain(row)

    async def get_device_command_batch_by_workflow_id(
        self, temporal_workflow_id: str
    ) -> DeviceCommandBatch | None:
        clean = temporal_workflow_id.strip()
        if not clean:
            return None
        stmt = (
            select(DeviceCommandBatchRecord)
            .where(DeviceCommandBatchRecord.temporal_workflow_id == clean)
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else device_command_batch_to_domain(row)

    async def list_batches_by_ids(self, batch_ids: Sequence[str]) -> tuple[BatchManifest, ...]:
        cleaned = list(dict.fromkeys(b.strip() for b in batch_ids if b.strip()))
        if not cleaned:
            return ()
        stmt = (
            select(BatchManifestRecord)
            .where(BatchManifestRecord.id.in_(cleaned))
            .order_by(desc(BatchManifestRecord.received_at_utc), desc(BatchManifestRecord.id))
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(batch_manifest_to_domain(r) for r in rows)

    async def get_orphan_quality_checks(self) -> tuple[OrphanCheckSummary, ...]:
        """Compute non-blocking business-key referential checks across canonical entities."""
        checks = (
            await self._run_orphan_check(
                check_key="meter_assets_missing_service_point",
                label="Meter Assets referencing un-synced Service Points",
                source_entity_key="meter_assets",
                target_entity_key="service_points",
                key_column=MeterAssetRecord.meter_serial,
                missing_predicate=(
                    (MeterAssetRecord.is_current.is_(True))
                    & (MeterAssetRecord.service_point_code.is_not(None))
                    & ~exists().where(
                        ServicePointRecord.service_point_code == MeterAssetRecord.service_point_code
                    )
                ),
            ),
            await self._run_orphan_check(
                check_key="meter_assets_missing_hes_binding",
                label="Active Meter Assets without a Head-End System routing binding",
                source_entity_key="meter_assets",
                target_entity_key="meter_hes_bindings",
                key_column=MeterAssetRecord.meter_serial,
                missing_predicate=(
                    (MeterAssetRecord.is_current.is_(True))
                    & (
                        MeterAssetRecord.lifecycle_status.in_(
                            ("INSTALLED", "ENERGIZED", "DISCONNECTED")
                        )
                    )
                    & ~exists().where(
                        MeterHesBindingRecord.meter_serial == MeterAssetRecord.meter_serial
                    )
                ),
            ),
            await self._run_orphan_check(
                check_key="service_points_missing_premise",
                label="Service Points referencing un-synced Premises",
                source_entity_key="service_points",
                target_entity_key="premises",
                key_column=ServicePointRecord.service_point_code,
                missing_predicate=(
                    (ServicePointRecord.premise_code.is_not(None))
                    & ~exists().where(PremiseRecord.premise_code == ServicePointRecord.premise_code)
                ),
            ),
            await self._run_orphan_check(
                check_key="service_points_missing_consumer",
                label="Service Points referencing un-synced Consumer accounts",
                source_entity_key="service_points",
                target_entity_key="consumers",
                key_column=ServicePointRecord.service_point_code,
                missing_predicate=(
                    (ServicePointRecord.account_number.is_not(None))
                    & ~exists().where(
                        ConsumerRecord.account_number == ServicePointRecord.account_number
                    )
                ),
            ),
            await self._run_orphan_check(
                check_key="grid_topology_missing_service_point",
                label="Grid Topology records referencing un-synced Service Points",
                source_entity_key="grid_topology",
                target_entity_key="service_points",
                key_column=GridTopologyRecord.service_point_code,
                missing_predicate=~exists().where(
                    ServicePointRecord.service_point_code == GridTopologyRecord.service_point_code
                ),
            ),
        )
        return checks
