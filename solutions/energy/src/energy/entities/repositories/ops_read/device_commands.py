"""DeviceCommand and DeviceCommandBatch read-only queries."""

from __future__ import annotations

from sqlalchemy import ColumnElement, desc, func, or_, select

from energy.entities.models import (
    DeviceCommand,
    DeviceCommandBatch,
)
from energy.entities.repositories.device_command_repository import (
    device_command_batch_to_domain,
    device_command_to_domain,
)
from energy.entities.repositories.ops_read._common import (
    _OpsReadBase,
    escape_ilike,
    validate_pagination,
)
from energy.entities.tables import DeviceCommandBatchRecord, DeviceCommandRecord


def _build_device_command_predicates(
    *,
    query: str | None = None,
    status: str | None = None,
    hes_vendor: str | None = None,
    batch_id: str | None = None,
) -> list[ColumnElement[bool]]:
    predicates: list[ColumnElement[bool]] = []
    if query and query.strip():
        pat = escape_ilike(query.strip())
        predicates.append(
            or_(
                DeviceCommandRecord.id.ilike(pat, escape="\\"),
                DeviceCommandRecord.external_command_id.ilike(pat, escape="\\"),
                DeviceCommandRecord.meter_serial.ilike(pat, escape="\\"),
                DeviceCommandRecord.account_number.ilike(pat, escape="\\"),
                DeviceCommandRecord.hes_command_id.ilike(pat, escape="\\"),
                DeviceCommandRecord.batch_id.ilike(pat, escape="\\"),
            )
        )
    if status and status.strip():
        predicates.append(DeviceCommandRecord.status == status.strip().upper())
    if hes_vendor and hes_vendor.strip():
        predicates.append(DeviceCommandRecord.hes_vendor == hes_vendor.strip().lower())
    if batch_id and batch_id.strip():
        predicates.append(DeviceCommandRecord.batch_id == batch_id.strip())
    return predicates


class _OpsDeviceCommandsMixin(_OpsReadBase):
    """Read-only queries for DeviceCommand and DeviceCommandBatch records."""

    async def list_device_commands(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[DeviceCommand, ...]:
        safe_limit, safe_offset = validate_pagination(limit, offset)
        predicates = _build_device_command_predicates(
            query=query,
            status=status,
            hes_vendor=hes_vendor,
            batch_id=batch_id,
        )
        stmt = (
            select(DeviceCommandRecord)
            .where(*predicates)
            .order_by(
                desc(DeviceCommandRecord.dispatched_at_utc).nulls_last(),
                desc(DeviceCommandRecord.expires_at_utc),
                desc(DeviceCommandRecord.id),
            )
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(device_command_to_domain(r) for r in rows)

    async def count_device_commands(
        self,
        *,
        query: str | None = None,
        status: str | None = None,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
    ) -> int:
        predicates = _build_device_command_predicates(
            query=query,
            status=status,
            hes_vendor=hes_vendor,
            batch_id=batch_id,
        )
        stmt = select(func.count(DeviceCommandRecord.id)).where(*predicates)
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_device_command_by_id_or_external(self, identifier: str) -> DeviceCommand | None:
        clean = identifier.strip()
        if not clean:
            return None
        by_pk = await self._session.get(DeviceCommandRecord, clean)
        if by_pk is not None:
            return device_command_to_domain(by_pk)
        stmt = (
            select(DeviceCommandRecord)
            .where(DeviceCommandRecord.external_command_id == clean)
            .order_by(
                desc(DeviceCommandRecord.dispatched_at_utc).nulls_last(),
                desc(DeviceCommandRecord.expires_at_utc),
                desc(DeviceCommandRecord.id),
            )
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else device_command_to_domain(row)

    async def list_device_command_batches(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[DeviceCommandBatch, ...]:
        safe_limit, safe_offset = validate_pagination(limit, offset)
        stmt = select(DeviceCommandBatchRecord)
        if status and status.strip():
            stmt = stmt.where(DeviceCommandBatchRecord.status == status.strip().upper())
        stmt = (
            stmt.order_by(
                desc(DeviceCommandBatchRecord.created_at_utc),
                desc(DeviceCommandBatchRecord.id),
            )
            .offset(safe_offset)
            .limit(safe_limit)
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(device_command_batch_to_domain(r) for r in rows)

    async def count_device_command_batches(self, *, status: str | None = None) -> int:
        stmt = select(func.count(DeviceCommandBatchRecord.id))
        if status and status.strip():
            stmt = stmt.where(DeviceCommandBatchRecord.status == status.strip().upper())
        return int((await self._session.execute(stmt)).scalar_one())

    async def get_device_command_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None:
        clean = batch_id.strip()
        if not clean:
            return None
        row = await self._session.get(DeviceCommandBatchRecord, clean)
        return None if row is None else device_command_batch_to_domain(row)

    async def get_device_command_batch_by_workflow_id(
        self, temporal_workflow_id: str
    ) -> DeviceCommandBatch | None:
        clean = temporal_workflow_id.strip()
        if not clean:
            return None
        stmt = (
            select(DeviceCommandBatchRecord)
            .where(DeviceCommandBatchRecord.temporal_workflow_id == clean)
            .limit(1)
        )
        row = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if row is None else device_command_batch_to_domain(row)
