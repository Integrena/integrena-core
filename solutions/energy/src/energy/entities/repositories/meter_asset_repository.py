"""Explicit SQLAlchemy Data Mapper repository for pure SCD Type-2 MeterAsset persistence."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

from sqlalchemy import Select, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DuplicateEntityError, ForeignKeyViolationError
from database.interceptors import intercept_db_errors
from energy.entities.models import (
    MeterAsset,
    MeterAssetRepositoryPort,
    MeterAssetVeeSnapshot,
    MeterLifecycleStatus,
    MeterTopologySnapshot,
)
from energy.entities.tables import (
    GridTopologyRecord,
    MeterAssetRecord,
    ServicePointRecord,
)
from seedwork import ConflictError, DomainError, Result, ValidationError

_SERIAL_CHUNK_SIZE = 5000


def meter_asset_to_domain(record: MeterAssetRecord) -> MeterAsset:
    """Explicit dot-notation mapper from ORM MeterAssetRecord to pure MeterAsset."""
    return MeterAsset(
        id=record.id,
        meter_serial=record.meter_serial,
        iana_timezone=record.iana_timezone,
        effective_from_utc=record.effective_from_utc,
        effective_to_utc=record.effective_to_utc,
        is_current=record.is_current,
        service_point_code=record.service_point_code,
        manufacturer=record.manufacturer,
        model_code=record.model_code,
        multiplier=record.multiplier,
        register_digits=record.register_digits,
        is_solar_bidirectional=record.is_solar_bidirectional,
        has_disconnect_relay=record.has_disconnect_relay,
        lifecycle_status=MeterLifecycleStatus(record.lifecycle_status),
        source_connection_id=record.source_connection_id,
        source_event_id=record.source_event_id,
        updated_at_utc=record.updated_at_utc,
    )


def meter_asset_to_record(asset: MeterAsset) -> MeterAssetRecord:
    """Explicit dot-notation mapper from pure MeterAsset to ORM MeterAssetRecord."""
    record = MeterAssetRecord(
        id=asset.id,
        meter_serial=asset.meter_serial,
        service_point_code=asset.service_point_code,
        manufacturer=asset.manufacturer,
        model_code=asset.model_code,
        iana_timezone=asset.iana_timezone,
        multiplier=asset.multiplier,
        register_digits=asset.register_digits,
        is_solar_bidirectional=asset.is_solar_bidirectional,
        has_disconnect_relay=asset.has_disconnect_relay,
        lifecycle_status=asset.lifecycle_status.value,
        effective_from_utc=asset.effective_from_utc,
        effective_to_utc=asset.effective_to_utc,
        is_current=asset.is_current,
        source_connection_id=asset.source_connection_id,
        source_event_id=asset.source_event_id,
    )
    if asset.updated_at_utc is not None:
        record.updated_at_utc = asset.updated_at_utc
    return record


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


def _clean_serials(meter_serials: Sequence[str]) -> list[str]:
    return sorted({s.strip() for s in meter_serials if s and s.strip()})


class SqlAlchemyMeterAssetRepository(MeterAssetRepositoryPort):
    """PostgreSQL SCD Type-2 repository for pure MeterAsset master data and read projections."""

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
        unique_serials = _clean_serials(meter_serials)
        found: dict[str, MeterAsset] = {}
        for idx in range(0, len(unique_serials), _SERIAL_CHUNK_SIZE):
            chunk = unique_serials[idx : idx + _SERIAL_CHUNK_SIZE]
            stmt = select(MeterAssetRecord).where(
                MeterAssetRecord.meter_serial.in_(chunk),
                MeterAssetRecord.is_current.is_(True),
            )
            for row in (await self._session.execute(stmt)).scalars().all():
                found[row.meter_serial] = meter_asset_to_domain(row)
        return found

    async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None:
        record = (
            await self._session.execute(build_effective_at_meter_stmt(meter_serial, at_utc))
        ).scalar_one_or_none()
        return None if record is None else meter_asset_to_domain(record)

    async def upsert_scd2(self, asset: MeterAsset) -> Result[MeterAsset, DomainError]:
        if not asset.is_current or asset.effective_to_utc is not None:
            return Result.fail(
                ValidationError(
                    code="INVALID_SCD2_INCOMING_STATE",
                    message=(
                        f"Incoming MeterAsset '{asset.meter_serial}' must be an active current "
                        "version (is_current=True, effective_to_utc=None)."
                    ),
                    remediation_hint="Create new MeterAsset versions via MeterAsset.create().",
                )
            )
        existing = (
            await self._session.execute(build_lock_current_meter_stmt(asset.meter_serial))
        ).scalar_one_or_none()
        if existing is not None:
            current = meter_asset_to_domain(existing)
            if current.has_same_business_state(asset):
                if asset.effective_from_utc < existing.effective_from_utc:
                    err = validate_scd2_transition(existing, asset)
                    if err is not None:
                        return Result.fail(err)
                # Idempotent no-op: identical business state never creates a new SCD-2 version.
                try:
                    async with self._session.begin_nested(), intercept_db_errors():
                        if asset.source_connection_id is not None:
                            existing.source_connection_id = asset.source_connection_id
                        if asset.source_event_id is not None:
                            existing.source_event_id = asset.source_event_id
                        existing.updated_at_utc = asset.updated_at_utc or datetime.now(UTC)
                        await self._session.flush()
                except ForeignKeyViolationError:
                    return Result.fail(
                        ValidationError(
                            code="INVALID_LINEAGE_REFERENCE",
                            message=(
                                f"MeterAsset '{asset.meter_serial}' references a non-existent "
                                "source_connection_id or source_event_id."
                            ),
                            remediation_hint="Verify parent connection and raw event records exist.",
                        )
                    )
                return Result.ok(meter_asset_to_domain(existing))
            err = validate_scd2_transition(existing, asset)
            if err is not None:
                return Result.fail(err)

        new_record = meter_asset_to_record(asset)
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is not None:
                    existing.effective_to_utc = asset.effective_from_utc
                    existing.is_current = False
                    existing.updated_at_utc = datetime.now(UTC)
                    await self._session.flush()
                self._session.add(new_record)
                await self._session.flush()
        except DuplicateEntityError:
            return Result.fail(
                ConflictError(
                    code="CONCURRENT_METER_ASSET_CONFLICT",
                    message=f"Concurrent active MeterAsset conflict for serial '{asset.meter_serial}'.",
                    remediation_hint="Retry the meter sync so the newer SCD-2 version serializes cleanly.",
                )
            )
        except ForeignKeyViolationError:
            return Result.fail(
                ValidationError(
                    code="INVALID_LINEAGE_REFERENCE",
                    message=(
                        f"MeterAsset '{asset.meter_serial}' references a non-existent "
                        "source_connection_id or source_event_id."
                    ),
                    remediation_hint="Verify parent connection and raw event records exist.",
                )
            )
        return Result.ok(meter_asset_to_domain(new_record))

    async def list_vee_snapshots_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Sequence[MeterAssetVeeSnapshot]:
        """Return ALL SCD-2 versions joined with business codes and GIS topology (one query/chunk)."""
        unique_serials = _clean_serials(meter_serials)
        snapshots: list[MeterAssetVeeSnapshot] = []
        for idx in range(0, len(unique_serials), _SERIAL_CHUNK_SIZE):
            chunk = unique_serials[idx : idx + _SERIAL_CHUNK_SIZE]
            stmt = (
                select(
                    MeterAssetRecord,
                    ServicePointRecord.premise_code,
                    GridTopologyRecord.feeder_id,
                    GridTopologyRecord.transformer_id,
                )
                .outerjoin(
                    ServicePointRecord,
                    ServicePointRecord.service_point_code == MeterAssetRecord.service_point_code,
                )
                .outerjoin(
                    GridTopologyRecord,
                    GridTopologyRecord.service_point_code == MeterAssetRecord.service_point_code,
                )
                .where(MeterAssetRecord.meter_serial.in_(chunk))
                .order_by(MeterAssetRecord.meter_serial, MeterAssetRecord.effective_from_utc)
            )
            for meter, premise_code, feeder_id, transformer_id in (
                await self._session.execute(stmt)
            ).all():
                snapshots.append(
                    MeterAssetVeeSnapshot(
                        meter_serial=meter.meter_serial,
                        iana_timezone=meter.iana_timezone,
                        effective_from_utc=meter.effective_from_utc,
                        effective_to_utc=meter.effective_to_utc,
                        service_point_code=meter.service_point_code,
                        premise_code=premise_code,
                        feeder_id=feeder_id,
                        transformer_id=transformer_id,
                        multiplier=meter.multiplier,
                        register_digits=meter.register_digits,
                        is_solar_bidirectional=meter.is_solar_bidirectional,
                    )
                )
        return tuple(snapshots)

    async def get_current_topology_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterTopologySnapshot]:
        """Single-round-trip (per chunk) current topology lookup for outage telemetry enrichment."""
        unique_serials = _clean_serials(meter_serials)
        found: dict[str, MeterTopologySnapshot] = {}
        for idx in range(0, len(unique_serials), _SERIAL_CHUNK_SIZE):
            chunk = unique_serials[idx : idx + _SERIAL_CHUNK_SIZE]
            stmt = (
                select(
                    MeterAssetRecord.meter_serial,
                    MeterAssetRecord.service_point_code,
                    GridTopologyRecord.feeder_id,
                    GridTopologyRecord.transformer_id,
                )
                .outerjoin(
                    GridTopologyRecord,
                    GridTopologyRecord.service_point_code == MeterAssetRecord.service_point_code,
                )
                .where(
                    MeterAssetRecord.meter_serial.in_(chunk),
                    MeterAssetRecord.is_current.is_(True),
                )
            )
            for serial, sp_code, feeder_id, transformer_id in (
                await self._session.execute(stmt)
            ).all():
                found[serial] = MeterTopologySnapshot(
                    meter_serial=serial,
                    service_point_code=sp_code,
                    feeder_id=feeder_id,
                    transformer_id=transformer_id,
                )
        return found


__all__ = [
    "SqlAlchemyMeterAssetRepository",
    "meter_asset_to_domain",
    "meter_asset_to_record",
]
