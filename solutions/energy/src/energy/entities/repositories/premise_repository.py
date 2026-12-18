"""Explicit SQLAlchemy Data Mapper repository for IEC 61968 CIM Premise entities."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from energy.entities.models import Premise, PremiseRepositoryPort, PremiseType
from energy.entities.repositories._master_upsert import upsert_by_business_key
from energy.entities.tables import PremiseRecord
from seedwork import DomainError, Result


def premise_to_domain(record: PremiseRecord) -> Premise:
    """Explicit dot-notation mapper from ORM PremiseRecord to pure Premise."""
    return Premise(
        id=record.id,
        premise_code=record.premise_code,
        street_address=record.street_address,
        city=record.city,
        state_region=record.state_region,
        postal_code=record.postal_code,
        country_code=record.country_code,
        premise_type=PremiseType(record.premise_type) if record.premise_type else None,
        latitude=record.latitude,
        longitude=record.longitude,
        source_connection_id=record.source_connection_id,
        source_event_id=record.source_event_id,
        updated_at_utc=record.updated_at_utc,
    )


def _apply_premise(record: PremiseRecord, premise: Premise) -> None:
    record.street_address = premise.street_address
    record.city = premise.city
    record.state_region = premise.state_region
    record.postal_code = premise.postal_code
    record.country_code = premise.country_code
    record.premise_type = premise.premise_type.value if premise.premise_type else None
    record.latitude = premise.latitude
    record.longitude = premise.longitude
    if premise.source_connection_id is not None:
        record.source_connection_id = premise.source_connection_id
    if premise.source_event_id is not None:
        record.source_event_id = premise.source_event_id
    if premise.updated_at_utc is not None:
        record.updated_at_utc = premise.updated_at_utc


class SqlAlchemyPremiseRepository(PremiseRepositoryPort):
    """Session-bound SQLAlchemy repository for IEC 61968 CIM Premise records."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, premise_id: str) -> Premise | None:
        record = await self._session.get(PremiseRecord, premise_id.strip())
        return None if record is None else premise_to_domain(record)

    async def get_by_code(self, premise_code: str) -> Premise | None:
        stmt = select(PremiseRecord).where(PremiseRecord.premise_code == premise_code.strip())
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else premise_to_domain(record)

    async def upsert(self, premise: Premise) -> Result[Premise, DomainError]:
        lock_stmt = (
            select(PremiseRecord)
            .where(PremiseRecord.premise_code == premise.premise_code)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return await upsert_by_business_key(
            session=self._session,
            lock_stmt=lock_stmt,
            entity_name="Premise",
            business_key=premise.premise_code,
            new_record=lambda: PremiseRecord(id=premise.id, premise_code=premise.premise_code),
            apply_fields=lambda rec: _apply_premise(rec, premise),
            to_domain=premise_to_domain,
        )
