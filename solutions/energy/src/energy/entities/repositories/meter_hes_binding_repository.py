"""Explicit SQLAlchemy Data Mapper repository for MeterHesBinding routing entities."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from energy.entities.models import (
    HesProtocol,
    MeterHesBinding,
    MeterHesBindingRepositoryPort,
)
from energy.entities.repositories._master_upsert import SERIAL_CHUNK_SIZE, upsert_by_business_key
from energy.entities.tables import MeterHesBindingRecord
from seedwork import DomainError, Result


def meter_hes_binding_to_domain(record: MeterHesBindingRecord) -> MeterHesBinding:
    """Explicit dot-notation mapper from ORM MeterHesBindingRecord to pure MeterHesBinding."""
    return MeterHesBinding(
        id=record.id,
        meter_serial=record.meter_serial,
        hes_vendor=record.hes_vendor,
        hes_endpoint_key=record.hes_endpoint_key,
        hes_device_id=record.hes_device_id,
        protocol=HesProtocol(record.protocol),
        source_connection_id=record.source_connection_id,
        source_event_id=record.source_event_id,
        updated_at_utc=record.updated_at_utc,
    )


def _apply_binding(record: MeterHesBindingRecord, binding: MeterHesBinding) -> None:
    record.hes_vendor = binding.hes_vendor
    record.hes_endpoint_key = binding.hes_endpoint_key
    record.hes_device_id = binding.hes_device_id
    record.protocol = binding.protocol.value
    if binding.source_connection_id is not None:
        record.source_connection_id = binding.source_connection_id
    if binding.source_event_id is not None:
        record.source_event_id = binding.source_event_id
    if binding.updated_at_utc is not None:
        record.updated_at_utc = binding.updated_at_utc


class SqlAlchemyMeterHesBindingRepository(MeterHesBindingRepositoryPort):
    """Session-bound SQLAlchemy repository for MeterHesBinding AMI routing records."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_serial(self, meter_serial: str) -> MeterHesBinding | None:
        stmt = select(MeterHesBindingRecord).where(
            MeterHesBindingRecord.meter_serial == meter_serial.strip()
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else meter_hes_binding_to_domain(record)

    async def get_by_serials(self, meter_serials: Sequence[str]) -> Mapping[str, MeterHesBinding]:
        unique = sorted({s.strip() for s in meter_serials if s and s.strip()})
        found: dict[str, MeterHesBinding] = {}
        for idx in range(0, len(unique), SERIAL_CHUNK_SIZE):
            chunk = unique[idx : idx + SERIAL_CHUNK_SIZE]
            stmt = select(MeterHesBindingRecord).where(
                MeterHesBindingRecord.meter_serial.in_(chunk)
            )
            for row in (await self._session.execute(stmt)).scalars().all():
                found[row.meter_serial] = meter_hes_binding_to_domain(row)
        return found

    async def list_by_hes(
        self,
        hes_vendor: str,
        hes_endpoint_key: str | None = None,
        *,
        limit: int = 5000,
        after_id: str | None = None,
    ) -> Sequence[MeterHesBinding]:
        if isinstance(limit, bool) or limit <= 0 or limit > 10_000:
            raise ValueError("limit must be an integer between 1 and 10000")
        stmt = select(MeterHesBindingRecord).where(
            MeterHesBindingRecord.hes_vendor == hes_vendor.strip().lower()
        )
        if hes_endpoint_key is not None:
            stmt = stmt.where(MeterHesBindingRecord.hes_endpoint_key == hes_endpoint_key.strip())
        if after_id is not None:
            stmt = stmt.where(MeterHesBindingRecord.id > after_id)
        stmt = stmt.order_by(MeterHesBindingRecord.id.asc()).limit(limit)
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(meter_hes_binding_to_domain(r) for r in rows)

    async def upsert(self, binding: MeterHesBinding) -> Result[MeterHesBinding, DomainError]:
        lock_stmt = (
            select(MeterHesBindingRecord)
            .where(MeterHesBindingRecord.meter_serial == binding.meter_serial)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return await upsert_by_business_key(
            session=self._session,
            lock_stmt=lock_stmt,
            entity_name="MeterHesBinding",
            business_key=binding.meter_serial,
            new_record=lambda: MeterHesBindingRecord(
                id=binding.id, meter_serial=binding.meter_serial
            ),
            apply_fields=lambda rec: _apply_binding(rec, binding),
            to_domain=meter_hes_binding_to_domain,
        )
