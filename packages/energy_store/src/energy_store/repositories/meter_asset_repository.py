"""Explicit SQLAlchemy Data Mapper repository for SCD Type-2 MeterAsset persistence."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from sqlalchemy import Select, and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from canonical import (
    MeterAsset,
    MeterAssetRepositoryPort,
    MeterStatus,
)
from database.exceptions import DuplicateEntityError
from database.interceptors import intercept_db_errors
from energy_store.models import MeterAssetRecord
from seedwork import ConflictError, DomainError, Result, ValidationError


def meter_asset_to_domain(record: MeterAssetRecord) -> MeterAsset:
    """Explicit dot-notation mapper from ORM MeterAssetRecord to pure MeterAsset."""
    return MeterAsset(
        id=record.id,
        meter_serial=record.meter_serial,
        hes_vendor=record.hes_vendor,
        hes_endpoint_key=record.hes_endpoint_key,
        hes_device_id=record.hes_device_id,
        iana_timezone=record.iana_timezone,
        effective_from_utc=record.effective_from_utc,
        effective_to_utc=record.effective_to_utc,
        is_current=record.is_current,
        service_point_id=record.service_point_id,
        premise_id=record.premise_id,
        sap_equipment_id=record.sap_equipment_id,
        transformer_id=record.transformer_id,
        feeder_id=record.feeder_id,
        multiplier=record.multiplier,
        register_digits=record.register_digits,
        is_solar_bidirectional=record.is_solar_bidirectional,
        status=MeterStatus(record.status),
        external_ids=dict(record.external_ids),
    )


def meter_asset_to_record(asset: MeterAsset) -> MeterAssetRecord:
    """Explicit dot-notation mapper from pure MeterAsset to ORM MeterAssetRecord."""
    return MeterAssetRecord(
        id=asset.id,
        meter_serial=asset.meter_serial,
        hes_vendor=asset.hes_vendor,
        hes_endpoint_key=asset.hes_endpoint_key,
        hes_device_id=asset.hes_device_id,
        service_point_id=asset.service_point_id,
        premise_id=asset.premise_id,
        sap_equipment_id=asset.sap_equipment_id,
        transformer_id=asset.transformer_id,
        feeder_id=asset.feeder_id,
        iana_timezone=asset.iana_timezone,
        multiplier=asset.multiplier,
        register_digits=asset.register_digits,
        is_solar_bidirectional=asset.is_solar_bidirectional,
        status=asset.status.value,
        effective_from_utc=asset.effective_from_utc,
        effective_to_utc=asset.effective_to_utc,
        is_current=asset.is_current,
        external_ids=dict(asset.external_ids),
    )


def build_current_meter_stmt(meter_serial: str) -> Select[MeterAssetRecord]:
    return select(MeterAssetRecord).where(
        MeterAssetRecord.meter_serial == meter_serial,
        MeterAssetRecord.is_current.is_(True),
    )


def build_lock_current_meter_stmt(meter_serial: str) -> Select[MeterAssetRecord]:
    return (
        select(MeterAssetRecord)
        .where(
            MeterAssetRecord.meter_serial == meter_serial,
            MeterAssetRecord.is_current.is_(True),
        )
        .with_for_update()
        .execution_options(populate_existing=True)
    )


def build_effective_at_meter_stmt(meter_serial: str, at_utc: datetime) -> Select[MeterAssetRecord]:
    return (
        select(MeterAssetRecord)
        .where(
            MeterAssetRecord.meter_serial == meter_serial,
            MeterAssetRecord.effective_from_utc <= at_utc,
            or_(
                MeterAssetRecord.effective_to_utc.is_(None),
                MeterAssetRecord.effective_to_utc > at_utc,
            ),
        )
        .order_by(MeterAssetRecord.effective_from_utc.desc())
        .limit(1)
    )


def build_list_current_meters_stmt(
    hes_vendor: str,
    hes_endpoint_key: str | None = None,
    *,
    limit: int = 5000,
    after_id: str | None = None,
) -> Select[MeterAssetRecord]:
    if limit <= 0 or limit > 10_000:
        raise ValueError("limit must be between 1 and 10000 for bounded keyset pagination.")
    conditions = [
        MeterAssetRecord.hes_vendor == hes_vendor,
        MeterAssetRecord.is_current.is_(True),
    ]
    if hes_endpoint_key is not None:
        conditions.append(MeterAssetRecord.hes_endpoint_key == hes_endpoint_key)
    if after_id is not None:
        conditions.append(MeterAssetRecord.id > after_id)
    return (
        select(MeterAssetRecord)
        .where(and_(*conditions))
        .order_by(MeterAssetRecord.id.asc())
        .limit(limit)
    )


def validate_scd2_transition(
    existing: MeterAssetRecord, incoming: MeterAsset
) -> DomainError | None:
    if incoming.effective_from_utc <= existing.effective_from_utc:
        return ValidationError(
            code="INVALID_SCD2_TRANSITION",
            message=(
                f"New effective_from_utc ({incoming.effective_from_utc.isoformat()}) "
                f"must be after existing active version ({existing.effective_from_utc.isoformat()})."
            ),
            remediation_hint="Ensure meter swap events carry strictly increasing UTC effective timestamps.",
        )
    return None


def close_scd2_record(existing: MeterAssetRecord, incoming: MeterAsset) -> None:
    existing.effective_to_utc = incoming.effective_from_utc
    existing.is_current = False


class SqlAlchemyMeterAssetRepository(MeterAssetRepositoryPort):
    """PostgreSQL SCD Type-2 repository for the Meter-to-HES Asset Directory."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_current_by_serial(self, meter_serial: str) -> MeterAsset | None:
        record = (
            await self._session.execute(build_current_meter_stmt(meter_serial))
        ).scalar_one_or_none()
        return None if record is None else meter_asset_to_domain(record)

    async def get_current_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterAsset]:
        unique_serials = sorted({s.strip() for s in meter_serials if s and s.strip()})
        if not unique_serials:
            return {}
        found: dict[str, MeterAsset] = {}
        chunk_size = 5000
        for idx in range(0, len(unique_serials), chunk_size):
            chunk = unique_serials[idx : idx + chunk_size]
            stmt = select(MeterAssetRecord).where(
                MeterAssetRecord.meter_serial.in_(chunk),
                MeterAssetRecord.is_current.is_(True),
            )
            rows = (await self._session.execute(stmt)).scalars().all()
            for row in rows:
                found[row.meter_serial] = meter_asset_to_domain(row)
        return found

    async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None:
        record = (
            await self._session.execute(build_effective_at_meter_stmt(meter_serial, at_utc))
        ).scalar_one_or_none()
        return None if record is None else meter_asset_to_domain(record)

    async def upsert_scd2(self, asset: MeterAsset) -> Result[MeterAsset, DomainError]:
        existing = (
            await self._session.execute(build_lock_current_meter_stmt(asset.meter_serial))
        ).scalar_one_or_none()
        if existing is not None:
            err = validate_scd2_transition(existing, asset)
            if err is not None:
                return Result.fail(err)
            close_scd2_record(existing, asset)
            await self._session.flush()

        new_record = meter_asset_to_record(asset)
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                self._session.add(new_record)
                await self._session.flush()
        except DuplicateEntityError:
            return Result.fail(
                ConflictError(
                    code="CONCURRENT_METER_ASSET_CONFLICT",
                    message=f"Concurrent active MeterAsset conflict for serial '{asset.meter_serial}'.",
                    remediation_hint="Retry the meter sync operation so the newer SCD-2 version serializes cleanly.",
                )
            )
        return Result.ok(meter_asset_to_domain(new_record))

    async def list_current_by_hes(
        self,
        hes_vendor: str,
        hes_endpoint_key: str | None = None,
        *,
        limit: int = 5000,
        after_id: str | None = None,
    ) -> Sequence[MeterAsset]:
        stmt = build_list_current_meters_stmt(
            hes_vendor,
            hes_endpoint_key,
            limit=limit,
            after_id=after_id,
        )
        records = (await self._session.execute(stmt)).scalars().all()
        return tuple(meter_asset_to_domain(rec) for rec in records)
