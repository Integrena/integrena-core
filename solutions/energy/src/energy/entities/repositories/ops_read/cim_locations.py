"""IEC 61968 CIM Consumer, Premise, and ServicePoint read-only queries."""

from __future__ import annotations

from sqlalchemy import ColumnElement, desc, func, or_, select

from energy.entities.models import (
    Consumer,
    Premise,
    ServicePoint,
)
from energy.entities.repositories.consumer_repository import consumer_to_domain
from energy.entities.repositories.ops_read._common import (
    _OpsReadBase,
    escape_ilike,
    validate_pagination,
)
from energy.entities.repositories.premise_repository import premise_to_domain
from energy.entities.repositories.service_point_repository import service_point_to_domain
from energy.entities.tables import ConsumerRecord, PremiseRecord, ServicePointRecord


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
        pattern = escape_ilike(query.strip())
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
        pattern = escape_ilike(query.strip())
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
        pattern = escape_ilike(query.strip())
        predicates.append(
            or_(
                ServicePointRecord.id.ilike(pattern, escape="\\"),
                ServicePointRecord.service_point_code.ilike(pattern, escape="\\"),
                ServicePointRecord.premise_code.ilike(pattern, escape="\\"),
                ServicePointRecord.account_number.ilike(pattern, escape="\\"),
            )
        )
    return predicates


class _OpsCimLocationsMixin(_OpsReadBase):
    """Read-only queries for Consumer, Premise, and ServicePoint master data."""

    async def list_consumers(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[Consumer, ...]:
        safe_limit, safe_offset = validate_pagination(limit, offset)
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
        safe_limit, safe_offset = validate_pagination(limit, offset)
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
        safe_limit, safe_offset = validate_pagination(limit, offset)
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
