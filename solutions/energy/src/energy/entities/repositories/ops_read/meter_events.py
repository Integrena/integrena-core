"""MeterEvent paginated listing, counting, exact lookup, and lineage search queries."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import ColumnElement, desc, func, or_, select

from energy.entities.models import (
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
)
from energy.entities.repositories.meter_event_repository import meter_event_to_domain
from energy.entities.repositories.ops_read._common import (
    _OpsReadBase,
    escape_ilike,
    require_aware_utc,
    validate_pagination,
)
from energy.entities.tables import MeterEventRecord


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
        pattern = escape_ilike(query.strip())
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
    safe_from = require_aware_utc(from_utc, field_name="from_utc")
    safe_to = require_aware_utc(to_utc, field_name="to_utc")
    if safe_from is not None:
        predicates.append(MeterEventRecord.detected_at_utc >= safe_from)
    if safe_to is not None:
        predicates.append(MeterEventRecord.detected_at_utc <= safe_to)
    return predicates


class _OpsMeterEventsMixin(_OpsReadBase):
    """Read-only queries for canonical MeterEvent records."""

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
        safe_limit, safe_offset = validate_pagination(limit, offset)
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

    async def find_meter_events_matching(
        self, query: str, *, limit: int = 25
    ) -> tuple[MeterEvent, ...]:
        safe_limit, _ = validate_pagination(limit, 0)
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
