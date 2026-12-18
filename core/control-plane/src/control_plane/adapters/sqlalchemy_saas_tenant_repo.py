"""SQLAlchemy repository adapter for ``control_saas_tenants``."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from control_plane.adapters._mappers import (
    delete_tenant_in_session,
    save_tenant_in_session,
    tenant_to_domain,
)
from control_plane.adapters.models import ControlSaasTenantRecord
from control_plane.domain import SaaSTenant
from control_plane.ports import SaaSTenantRepositoryPort
from database import SessionProviderPort, run_db_read, run_db_write_result
from seedwork import DomainError, Result


class SqlAlchemySaaSTenantRepository(SaaSTenantRepositoryPort):
    """Control Plane PostgreSQL adapter for ``control_saas_tenants``."""

    def __init__(self, *, control_plane_db: SessionProviderPort) -> None:
        self._db = control_plane_db

    async def get_by_id(self, tenant_id: str) -> SaaSTenant | None:
        clean = tenant_id.strip()
        if not clean:
            return None

        async def _op(session: AsyncSession) -> SaaSTenant | None:
            row = await session.get(ControlSaasTenantRecord, clean)
            return tenant_to_domain(row) if row is not None else None

        return await run_db_read(self._db, _op)

    async def find_by_slug(self, slug: str) -> SaaSTenant | None:
        clean = slug.strip().lower()
        if not clean:
            return None

        async def _op(session: AsyncSession) -> SaaSTenant | None:
            stmt = select(ControlSaasTenantRecord).where(ControlSaasTenantRecord.slug == clean)
            row = (await session.execute(stmt)).scalar_one_or_none()
            return tenant_to_domain(row) if row is not None else None

        return await run_db_read(self._db, _op)

    async def list_all(self) -> tuple[SaaSTenant, ...]:
        async def _op(session: AsyncSession) -> tuple[SaaSTenant, ...]:
            stmt = select(ControlSaasTenantRecord).order_by(
                ControlSaasTenantRecord.created_at_utc.asc()
            )
            rows = (await session.execute(stmt)).scalars().all()
            return tuple(tenant_to_domain(r) for r in rows)

        return await run_db_read(self._db, _op)

    async def save(self, tenant: SaaSTenant) -> Result[SaaSTenant, DomainError]:
        async def _op(session: AsyncSession) -> Result[SaaSTenant, DomainError]:
            return await save_tenant_in_session(session, tenant)

        return await run_db_write_result(self._db, _op)

    async def delete(self, tenant_id: str) -> Result[None, DomainError]:
        async def _op(session: AsyncSession) -> Result[None, DomainError]:
            return await delete_tenant_in_session(session, tenant_id)

        return await run_db_write_result(self._db, _op)


__all__ = ["SqlAlchemySaaSTenantRepository"]
