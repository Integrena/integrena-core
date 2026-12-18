"""SQLAlchemy repository adapter for ``control_tenant_memberships``."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from control_plane.adapters._mappers import (
    count_active_memberships_in_session,
    delete_membership_in_session,
    member_to_domain,
    save_membership_in_session,
)
from control_plane.adapters.models import ControlTenantMembershipRecord
from control_plane.domain import TenantMembership
from control_plane.ports import MembershipRepositoryPort
from database import SessionProviderPort, run_db_read, run_db_write_result
from seedwork import DomainError, Result


class SqlAlchemyMembershipRepository(MembershipRepositoryPort):
    """Control Plane PostgreSQL adapter for ``control_tenant_memberships``."""

    def __init__(self, *, control_plane_db: SessionProviderPort) -> None:
        self._db = control_plane_db

    async def get_for_user_and_tenant(
        self, *, tenant_id: str, user_id: str
    ) -> TenantMembership | None:
        async def _op(session: AsyncSession) -> TenantMembership | None:
            stmt = select(ControlTenantMembershipRecord).where(
                ControlTenantMembershipRecord.tenant_id == tenant_id.strip(),
                ControlTenantMembershipRecord.user_id == user_id.strip(),
            )
            row = (await session.execute(stmt)).scalar_one_or_none()
            return member_to_domain(row) if row is not None else None

        return await run_db_read(self._db, _op)

    async def list_for_tenant(self, tenant_id: str) -> tuple[TenantMembership, ...]:
        async def _op(session: AsyncSession) -> tuple[TenantMembership, ...]:
            stmt = (
                select(ControlTenantMembershipRecord)
                .where(ControlTenantMembershipRecord.tenant_id == tenant_id.strip())
                .order_by(ControlTenantMembershipRecord.created_at_utc.asc())
            )
            rows = (await session.execute(stmt)).scalars().all()
            return tuple(member_to_domain(r) for r in rows)

        return await run_db_read(self._db, _op)

    async def count_active_for_user(self, user_id: str) -> int:
        async def _op(session: AsyncSession) -> int:
            return await count_active_memberships_in_session(session, user_id)

        return await run_db_read(self._db, _op)

    async def save(self, membership: TenantMembership) -> Result[TenantMembership, DomainError]:
        async def _op(session: AsyncSession) -> Result[TenantMembership, DomainError]:
            return await save_membership_in_session(session, membership)

        return await run_db_write_result(self._db, _op)

    async def delete(self, *, tenant_id: str, user_id: str) -> Result[None, DomainError]:
        async def _op(session: AsyncSession) -> Result[None, DomainError]:
            return await delete_membership_in_session(session, tenant_id=tenant_id, user_id=user_id)

        return await run_db_write_result(self._db, _op)


__all__ = ["SqlAlchemyMembershipRepository"]
