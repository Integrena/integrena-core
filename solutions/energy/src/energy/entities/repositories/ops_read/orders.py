"""ServiceOrder and WorkOrder read-only listing, counting, and lineage queries."""

from __future__ import annotations

from sqlalchemy import ColumnElement, desc, func, or_, select

from energy.entities.models import (
    ServiceOrder,
    WorkOrder,
)
from energy.entities.repositories.ops_read._common import (
    _OpsReadBase,
    escape_ilike,
    validate_pagination,
)
from energy.entities.repositories.transactional_repositories import (
    service_order_to_domain,
    work_order_to_domain,
)
from energy.entities.tables import ServiceOrderRecord, WorkOrderRecord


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
        pattern = escape_ilike(query.strip())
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
        pattern = escape_ilike(query.strip())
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


class _OpsOrdersMixin(_OpsReadBase):
    """Read-only queries for canonical ServiceOrder and WorkOrder records."""

    async def find_service_orders_matching(
        self, query: str, *, limit: int = 25
    ) -> tuple[ServiceOrder, ...]:
        safe_limit, _ = validate_pagination(limit, 0)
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
        safe_limit, _ = validate_pagination(limit, 0)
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

    async def list_service_orders(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[ServiceOrder, ...]:
        safe_limit, safe_offset = validate_pagination(limit, offset)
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
        safe_limit, safe_offset = validate_pagination(limit, offset)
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
