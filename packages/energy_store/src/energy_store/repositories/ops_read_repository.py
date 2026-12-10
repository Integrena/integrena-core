"""Read-only CQRS query repository serving Energy Operations Cockpit paginated & search views."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import ColumnElement, desc, exists, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from canonical import (
    BatchManifest,
    BatchStatus,
    DeliveryLedgerEntry,
    DeliveryStatus,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    MeterAsset,
    OpsHealthMetricsSnapshot,
    OutageRecord,
    OutageStatus,
    ServiceOrder,
    WorkOrder,
)
from energy_store.models import (
    BatchManifestRecord,
    DeliveryLedgerRecord,
    ExtractionJobRecord,
    ExtractionSliceRecord,
    MeterAssetRecord,
    OutageRecordOrm,
    ServiceOrderRecord,
    WorkOrderRecord,
)
from energy_store.repositories._validation import validate_aware_utc
from energy_store.repositories.batch_manifest_repository import batch_manifest_to_domain
from energy_store.repositories.extraction_job_repository import (
    extraction_job_to_domain,
    extraction_slice_to_domain,
)
from energy_store.repositories.meter_asset_repository import meter_asset_to_domain
from energy_store.repositories.outage_repository import outage_to_domain
from energy_store.repositories.transactional_repositories import (
    delivery_ledger_to_domain,
    service_order_to_domain,
    work_order_to_domain,
)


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
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = [MeterAssetRecord.is_current.is_(True)]
    if hes_vendor and hes_vendor.strip():
        predicates.append(MeterAssetRecord.hes_vendor == hes_vendor.strip().lower())
    if status and status.strip():
        predicates.append(MeterAssetRecord.status == status.strip().upper())
    if query and query.strip():
        pattern = _escape_ilike(query.strip())
        predicates.append(
            or_(
                MeterAssetRecord.id.ilike(pattern, escape="\\"),
                MeterAssetRecord.meter_serial.ilike(pattern, escape="\\"),
                MeterAssetRecord.service_point_id.ilike(pattern, escape="\\"),
                MeterAssetRecord.feeder_id.ilike(pattern, escape="\\"),
                MeterAssetRecord.transformer_id.ilike(pattern, escape="\\"),
            )
        )
    return predicates


def _build_service_order_predicates(
    *,
    query: str | None,
    status: str | None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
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
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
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


def _build_outage_predicates(
    *,
    status: OutageStatus | str | None = None,
    feeder_id: str | None = None,
    transformer_id: str | None = None,
    meter_serial: str | None = None,
    from_utc: datetime | None = None,
    to_utc: datetime | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if status is not None:
        status_val = status.value if isinstance(status, OutageStatus) else status.strip().upper()
        if status_val:
            predicates.append(OutageRecordOrm.status == status_val)
    if feeder_id and feeder_id.strip():
        predicates.append(OutageRecordOrm.feeder_id == feeder_id.strip())
    if transformer_id and transformer_id.strip():
        predicates.append(OutageRecordOrm.transformer_id == transformer_id.strip())
    if meter_serial and meter_serial.strip():
        predicates.append(OutageRecordOrm.meter_serial == meter_serial.strip())
    safe_from = _require_aware_utc(from_utc, field_name="from_utc")
    safe_to = _require_aware_utc(to_utc, field_name="to_utc")
    if safe_from is not None:
        predicates.append(OutageRecordOrm.detected_at_utc >= safe_from)
    if safe_to is not None:
        predicates.append(OutageRecordOrm.detected_at_utc <= safe_to)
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

        # Single scan of outages using PostgreSQL FILTER aggregates.
        outages_stmt = select(
            func.count(OutageRecordOrm.id).filter(
                OutageRecordOrm.status.in_((OutageStatus.OPEN.value, OutageStatus.ESCALATING.value))
            ),
            func.count(OutageRecordOrm.id).filter(
                OutageRecordOrm.status == OutageStatus.ESCALATED.value
            ),
        )
        open_outages_raw, escalated_outages_raw = (await self._session.execute(outages_stmt)).one()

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
            open_outages=int(open_outages_raw),
            escalated_outages=int(escalated_outages_raw),
            failed_deliveries_24h=failed_deliv,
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

    async def list_outages(
        self,
        *,
        status: OutageStatus | str | None = None,
        feeder_id: str | None = None,
        transformer_id: str | None = None,
        meter_serial: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[OutageRecord, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_outage_predicates(
            status=status,
            feeder_id=feeder_id,
            transformer_id=transformer_id,
            meter_serial=meter_serial,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = (
            select(OutageRecordOrm)
            .where(*predicates)
            .order_by(desc(OutageRecordOrm.detected_at_utc), desc(OutageRecordOrm.id))
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(outage_to_domain(r) for r in rows)

    async def count_outages(
        self,
        *,
        status: OutageStatus | str | None = None,
        feeder_id: str | None = None,
        transformer_id: str | None = None,
        meter_serial: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
    ) -> int:
        predicates = _build_outage_predicates(
            status=status,
            feeder_id=feeder_id,
            transformer_id=transformer_id,
            meter_serial=meter_serial,
            from_utc=from_utc,
            to_utc=to_utc,
        )
        stmt = select(func.count(OutageRecordOrm.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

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
        self, service_point_id: str, *, limit: int = 10
    ) -> tuple[MeterAsset, ...]:
        safe_limit, _ = _validate_pagination(limit, 0)
        clean = service_point_id.strip()
        if not clean:
            return ()
        stmt = (
            select(MeterAssetRecord)
            .where(
                MeterAssetRecord.service_point_id == clean,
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

    async def find_outages_matching(
        self, query: str, *, limit: int = 25
    ) -> tuple[OutageRecord, ...]:
        safe_limit, _ = _validate_pagination(limit, 0)
        clean = query.strip()
        if not clean:
            return ()
        stmt = (
            select(OutageRecordOrm)
            .where(
                or_(
                    OutageRecordOrm.id == clean,
                    OutageRecordOrm.external_outage_id == clean,
                    OutageRecordOrm.service_point_id == clean,
                    OutageRecordOrm.meter_serial == clean,
                )
            )
            .order_by(desc(OutageRecordOrm.detected_at_utc))
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(outage_to_domain(r) for r in rows)

    async def list_meter_assets(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[MeterAsset, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_meter_asset_predicates(
            query=query,
            hes_vendor=hes_vendor,
            status=status,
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
    ) -> int:
        predicates = _build_meter_asset_predicates(
            query=query,
            hes_vendor=hes_vendor,
            status=status,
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
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[ServiceOrder, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_service_order_predicates(query=query, status=status)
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
    ) -> int:
        predicates = _build_service_order_predicates(query=query, status=status)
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
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[WorkOrder, ...]:
        safe_limit, safe_offset = _validate_pagination(limit, offset)
        predicates = _build_work_order_predicates(query=query, status=status)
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
    ) -> int:
        predicates = _build_work_order_predicates(query=query, status=status)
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
