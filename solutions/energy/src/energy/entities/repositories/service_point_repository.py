"""Explicit SQLAlchemy Data Mapper repository for IEC 61968 CIM ServicePoint entities."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from energy.entities.models import (
    CommodityType,
    ServicePoint,
    ServicePointLifecycleStatus,
    ServicePointRepositoryPort,
)
from energy.entities.repositories._master_upsert import SERIAL_CHUNK_SIZE, upsert_by_business_key
from energy.entities.tables import ServicePointRecord
from seedwork import DomainError, Result


def service_point_to_domain(record: ServicePointRecord) -> ServicePoint:
    """Explicit dot-notation mapper from ORM ServicePointRecord to pure ServicePoint."""
    return ServicePoint(
        id=record.id,
        service_point_code=record.service_point_code,
        premise_code=record.premise_code,
        account_number=record.account_number,
        commodity_type=CommodityType(record.commodity_type),
        voltage_level=record.voltage_level,
        service_class=record.service_class,
        lifecycle_status=ServicePointLifecycleStatus(record.lifecycle_status),
        source_connection_id=record.source_connection_id,
        source_event_id=record.source_event_id,
        updated_at_utc=record.updated_at_utc,
    )


def _apply_service_point(record: ServicePointRecord, sp: ServicePoint) -> None:
    record.premise_code = sp.premise_code
    record.account_number = sp.account_number
    record.commodity_type = sp.commodity_type.value
    record.voltage_level = sp.voltage_level
    record.service_class = sp.service_class
    record.lifecycle_status = sp.lifecycle_status.value
    if sp.source_connection_id is not None:
        record.source_connection_id = sp.source_connection_id
    if sp.source_event_id is not None:
        record.source_event_id = sp.source_event_id
    if sp.updated_at_utc is not None:
        record.updated_at_utc = sp.updated_at_utc


class SqlAlchemyServicePointRepository(ServicePointRepositoryPort):
    """Session-bound SQLAlchemy repository for IEC 61968 CIM ServicePoint records."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, service_point_id: str) -> ServicePoint | None:
        record = await self._session.get(ServicePointRecord, service_point_id.strip())
        return None if record is None else service_point_to_domain(record)

    async def get_by_code(self, service_point_code: str) -> ServicePoint | None:
        stmt = select(ServicePointRecord).where(
            ServicePointRecord.service_point_code == service_point_code.strip()
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else service_point_to_domain(record)

    async def get_by_codes(self, service_point_codes: Sequence[str]) -> Mapping[str, ServicePoint]:
        cleaned = list(dict.fromkeys(c.strip() for c in service_point_codes if c.strip()))
        if not cleaned:
            return {}
        found: dict[str, ServicePoint] = {}
        for offset in range(0, len(cleaned), SERIAL_CHUNK_SIZE):
            chunk = cleaned[offset : offset + SERIAL_CHUNK_SIZE]
            stmt = select(ServicePointRecord).where(
                ServicePointRecord.service_point_code.in_(chunk)
            )
            for row in (await self._session.execute(stmt)).scalars().all():
                found[row.service_point_code] = service_point_to_domain(row)
        return found

    async def upsert(self, service_point: ServicePoint) -> Result[ServicePoint, DomainError]:
        lock_stmt = (
            select(ServicePointRecord)
            .where(ServicePointRecord.service_point_code == service_point.service_point_code)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return await upsert_by_business_key(
            session=self._session,
            lock_stmt=lock_stmt,
            entity_name="ServicePoint",
            business_key=service_point.service_point_code,
            new_record=lambda: ServicePointRecord(
                id=service_point.id,
                service_point_code=service_point.service_point_code,
            ),
            apply_fields=lambda rec: _apply_service_point(rec, service_point),
            to_domain=service_point_to_domain,
        )
