"""SQLAlchemy repository adapter for ``control_app_subscriptions``."""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from control_plane.adapters._mappers import save_subscription_in_session, sub_to_domain
from control_plane.adapters.models import ControlAppSubscriptionRecord
from control_plane.domain import AppSubscription
from control_plane.ports import AppSubscriptionRepositoryPort
from database import SessionProviderPort, run_db_read, run_db_write_result
from seedwork import DomainError, Result


class SqlAlchemyAppSubscriptionRepository(AppSubscriptionRepositoryPort):
    """Control Plane PostgreSQL adapter for ``control_app_subscriptions``."""

    def __init__(self, *, control_plane_db: SessionProviderPort) -> None:
        self._db = control_plane_db

    async def get(self, *, tenant_id: str, app_slug: str) -> AppSubscription | None:
        clean_tid = tenant_id.strip()
        clean_app = app_slug.strip().lower()
        if not clean_tid or not clean_app:
            return None

        async def _op(session: AsyncSession) -> AppSubscription | None:
            stmt = select(ControlAppSubscriptionRecord).where(
                ControlAppSubscriptionRecord.tenant_id == clean_tid,
                ControlAppSubscriptionRecord.app_slug == clean_app,
            )
            row = (await session.execute(stmt)).scalar_one_or_none()
            return sub_to_domain(row) if row is not None else None

        return await run_db_read(self._db, _op)

    async def list_for_tenant(self, tenant_id: str) -> tuple[AppSubscription, ...]:
        clean_tid = tenant_id.strip()
        if not clean_tid:
            return ()

        async def _op(session: AsyncSession) -> tuple[AppSubscription, ...]:
            stmt = (
                select(ControlAppSubscriptionRecord)
                .where(ControlAppSubscriptionRecord.tenant_id == clean_tid)
                .order_by(ControlAppSubscriptionRecord.app_slug.asc())
            )
            rows = (await session.execute(stmt)).scalars().all()
            return tuple(sub_to_domain(r) for r in rows)

        return await run_db_read(self._db, _op)

    async def save(self, subscription: AppSubscription) -> Result[AppSubscription, DomainError]:
        async def _op(session: AsyncSession) -> Result[AppSubscription, DomainError]:
            return await save_subscription_in_session(session, subscription)

        return await run_db_write_result(self._db, _op)


__all__ = ["SqlAlchemyAppSubscriptionRepository"]
