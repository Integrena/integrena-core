"""Explicit SQLAlchemy Data Mapper repository for IEC 61968 CIM Consumer entities."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from energy.entities.models import (
    Consumer,
    ConsumerLifecycleStatus,
    ConsumerRepositoryPort,
    ConsumerType,
)
from energy.entities.repositories._master_upsert import SERIAL_CHUNK_SIZE, upsert_by_business_key
from energy.entities.tables import ConsumerRecord
from seedwork import DomainError, Result


def consumer_to_domain(record: ConsumerRecord) -> Consumer:
    """Explicit dot-notation mapper from ORM ConsumerRecord to pure Consumer."""
    return Consumer(
        id=record.id,
        account_number=record.account_number,
        full_name=record.full_name,
        consumer_type=ConsumerType(record.consumer_type),
        email=record.email,
        phone=record.phone,
        billing_cycle=record.billing_cycle,
        lifecycle_status=ConsumerLifecycleStatus(record.lifecycle_status),
        is_life_support=record.is_life_support,
        is_critical_infrastructure=record.is_critical_infrastructure,
        effective_from_utc=record.effective_from_utc,
        source_connection_id=record.source_connection_id,
        source_event_id=record.source_event_id,
        updated_at_utc=record.updated_at_utc,
    )


def _apply_consumer(record: ConsumerRecord, consumer: Consumer) -> None:
    record.full_name = consumer.full_name
    record.consumer_type = consumer.consumer_type.value
    record.email = consumer.email
    record.phone = consumer.phone
    record.billing_cycle = consumer.billing_cycle
    record.lifecycle_status = consumer.lifecycle_status.value
    record.is_life_support = consumer.is_life_support
    record.is_critical_infrastructure = consumer.is_critical_infrastructure
    record.effective_from_utc = consumer.effective_from_utc
    if consumer.source_connection_id is not None:
        record.source_connection_id = consumer.source_connection_id
    if consumer.source_event_id is not None:
        record.source_event_id = consumer.source_event_id
    if consumer.updated_at_utc is not None:
        record.updated_at_utc = consumer.updated_at_utc


class SqlAlchemyConsumerRepository(ConsumerRepositoryPort):
    """Session-bound SQLAlchemy repository for IEC 61968 CIM Consumer records."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, consumer_id: str) -> Consumer | None:
        record = await self._session.get(ConsumerRecord, consumer_id.strip())
        return None if record is None else consumer_to_domain(record)

    async def get_by_account_number(self, account_number: str) -> Consumer | None:
        stmt = select(ConsumerRecord).where(ConsumerRecord.account_number == account_number.strip())
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else consumer_to_domain(record)

    async def get_by_account_numbers(
        self, account_numbers: Sequence[str]
    ) -> Mapping[str, Consumer]:
        cleaned = list(dict.fromkeys(a.strip() for a in account_numbers if a.strip()))
        if not cleaned:
            return {}
        found: dict[str, Consumer] = {}
        for offset in range(0, len(cleaned), SERIAL_CHUNK_SIZE):
            chunk = cleaned[offset : offset + SERIAL_CHUNK_SIZE]
            stmt = select(ConsumerRecord).where(ConsumerRecord.account_number.in_(chunk))
            for row in (await self._session.execute(stmt)).scalars().all():
                found[row.account_number] = consumer_to_domain(row)
        return found

    async def upsert(self, consumer: Consumer) -> Result[Consumer, DomainError]:
        lock_stmt = (
            select(ConsumerRecord)
            .where(ConsumerRecord.account_number == consumer.account_number)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return await upsert_by_business_key(
            session=self._session,
            lock_stmt=lock_stmt,
            entity_name="Consumer",
            business_key=consumer.account_number,
            new_record=lambda: ConsumerRecord(
                id=consumer.id, account_number=consumer.account_number
            ),
            apply_fields=lambda rec: _apply_consumer(rec, consumer),
            to_domain=consumer_to_domain,
        )
