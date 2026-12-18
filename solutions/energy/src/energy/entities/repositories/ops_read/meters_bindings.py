"""MeterAsset and MeterHesBinding read-only queries."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from sqlalchemy import ColumnElement, desc, exists, func, or_, select

from energy.entities.models import (
    MeterAsset,
    MeterHesBinding,
)
from energy.entities.repositories.meter_asset_repository import meter_asset_to_domain
from energy.entities.repositories.meter_hes_binding_repository import meter_hes_binding_to_domain
from energy.entities.repositories.ops_read._common import (
    SERIAL_CHUNK_SIZE,
    _OpsReadBase,
    escape_ilike,
    validate_pagination,
)
from energy.entities.tables import MeterAssetRecord, MeterHesBindingRecord


def _build_meter_asset_predicates(
    *,
    query: str | None,
    hes_vendor: str | None,
    status: str | None,
    source_connection_id: str | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = [MeterAssetRecord.is_current.is_(True)]
    if source_connection_id and source_connection_id.strip():
        predicates.append(MeterAssetRecord.source_connection_id == source_connection_id.strip())
    if hes_vendor and hes_vendor.strip():
        predicates.append(
            exists(
                select(MeterHesBindingRecord.id).where(
                    MeterHesBindingRecord.meter_serial == MeterAssetRecord.meter_serial,
                    MeterHesBindingRecord.hes_vendor == hes_vendor.strip().lower(),
                )
            )
        )
    if status and status.strip():
        predicates.append(MeterAssetRecord.lifecycle_status == status.strip().upper())
    if query and query.strip():
        pattern = escape_ilike(query.strip())
        predicates.append(
            or_(
                MeterAssetRecord.id.ilike(pattern, escape="\\"),
                MeterAssetRecord.meter_serial.ilike(pattern, escape="\\"),
                MeterAssetRecord.service_point_code.ilike(pattern, escape="\\"),
            )
        )
    return predicates


def _build_meter_hes_binding_predicates(
    *,
    query: str | None,
    hes_vendor: str | None,
    source_connection_id: str | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if source_connection_id and source_connection_id.strip():
        predicates.append(
            MeterHesBindingRecord.source_connection_id == source_connection_id.strip()
        )
    if hes_vendor and hes_vendor.strip():
        predicates.append(MeterHesBindingRecord.hes_vendor == hes_vendor.strip().lower())
    if query and query.strip():
        pattern = escape_ilike(query.strip())
        predicates.append(
            or_(
                MeterHesBindingRecord.id.ilike(pattern, escape="\\"),
                MeterHesBindingRecord.meter_serial.ilike(pattern, escape="\\"),
                MeterHesBindingRecord.hes_vendor.ilike(pattern, escape="\\"),
                MeterHesBindingRecord.hes_endpoint_key.ilike(pattern, escape="\\"),
                MeterHesBindingRecord.hes_device_id.ilike(pattern, escape="\\"),
            )
        )
    return predicates


class _OpsMetersBindingsMixin(_OpsReadBase):
    """Read-only queries for MeterAsset and MeterHesBinding records."""

    async def find_meter_assets_by_service_point(
        self, service_point_code: str, *, limit: int = 10
    ) -> tuple[MeterAsset, ...]:
        safe_limit, _ = validate_pagination(limit, 0)
        clean = service_point_code.strip()
        if not clean:
            return ()
        stmt = (
            select(MeterAssetRecord)
            .where(
                MeterAssetRecord.service_point_code == clean,
                MeterAssetRecord.is_current.is_(True),
            )
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(meter_asset_to_domain(r) for r in rows)

    async def list_meter_assets(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        status: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[MeterAsset, ...]:
        safe_limit, safe_offset = validate_pagination(limit, offset)
        predicates = _build_meter_asset_predicates(
            query=query,
            hes_vendor=hes_vendor,
            status=status,
            source_connection_id=source_connection_id,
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
        source_connection_id: str | None = None,
    ) -> int:
        predicates = _build_meter_asset_predicates(
            query=query,
            hes_vendor=hes_vendor,
            status=status,
            source_connection_id=source_connection_id,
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

    async def list_meter_hes_bindings(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[MeterHesBinding, ...]:
        safe_limit, safe_offset = validate_pagination(limit, offset)
        predicates = _build_meter_hes_binding_predicates(
            query=query, hes_vendor=hes_vendor, source_connection_id=source_connection_id
        )
        stmt = (
            select(MeterHesBindingRecord)
            .where(*predicates)
            .order_by(
                desc(MeterHesBindingRecord.updated_at_utc),
                MeterHesBindingRecord.meter_serial.asc(),
            )
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(meter_hes_binding_to_domain(r) for r in rows)

    async def count_meter_hes_bindings(
        self,
        *,
        query: str | None = None,
        hes_vendor: str | None = None,
        source_connection_id: str | None = None,
    ) -> int:
        predicates = _build_meter_hes_binding_predicates(
            query=query, hes_vendor=hes_vendor, source_connection_id=source_connection_id
        )
        stmt = select(func.count(MeterHesBindingRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_meter_hes_binding_by_id_or_serial(
        self, identifier: str
    ) -> MeterHesBinding | None:
        clean = identifier.strip()
        if not clean:
            return None
        stmt = (
            select(MeterHesBindingRecord)
            .where(
                or_(
                    MeterHesBindingRecord.id == clean,
                    MeterHesBindingRecord.meter_serial == clean,
                )
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else meter_hes_binding_to_domain(row)

    async def get_hes_bindings_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterHesBinding]:
        clean = sorted({s.strip() for s in meter_serials if s.strip()})
        found: dict[str, MeterHesBinding] = {}
        for idx in range(0, len(clean), SERIAL_CHUNK_SIZE):
            chunk = clean[idx : idx + SERIAL_CHUNK_SIZE]
            stmt = select(MeterHesBindingRecord).where(
                MeterHesBindingRecord.meter_serial.in_(chunk)
            )
            for row in (await self._session.execute(stmt)).scalars().all():
                found[row.meter_serial] = meter_hes_binding_to_domain(row)
        return found
