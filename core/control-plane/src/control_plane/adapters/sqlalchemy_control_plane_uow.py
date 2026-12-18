"""Single-transaction SQLAlchemy Unit of Work spanning Control Plane + identity tables."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from control_plane.adapters._mappers import (
    count_active_memberships_in_session,
    delete_membership_in_session,
    delete_tenant_in_session,
    idem_to_domain,
    member_to_domain,
    promotion_to_domain,
    save_idempotency_in_session,
    save_membership_in_session,
    save_promotion_in_session,
    save_subscription_in_session,
    save_tenant_in_session,
    sub_to_domain,
    tenant_to_domain,
)
from control_plane.adapters.models import (
    ControlAppSubscriptionRecord,
    ControlCellPromotionRecord,
    ControlIdempotencyKeyRecord,
    ControlSaasTenantRecord,
    ControlTenantMembershipRecord,
)
from control_plane.domain import (
    AppSubscription,
    DedicatedCellExportPlan,
    IdempotencyRecord,
    SaaSTenant,
    TenantMembership,
)
from control_plane.ports import (
    AppSubscriptionRepositoryPort,
    CellPromotionRepositoryPort,
    ControlPlaneUnitOfWorkPort,
    ControlPlaneUnitOfWorkScopePort,
    IdempotencyRepositoryPort,
    MembershipRepositoryPort,
    SaaSTenantRepositoryPort,
)
from database import BaseSqlAlchemyUnitOfWork, SessionProviderPort
from identity.adapters import (
    SessionExternalIdentityRepository,
    SessionUserDirectoryRepository,
)
from identity.ports import ExternalIdentityRepositoryPort, UserDirectoryRepositoryPort
from seedwork import DomainError, Result


class _TxTenantRepo(SaaSTenantRepositoryPort):
    def __init__(self, session: AsyncSession) -> None:
        self._s = session

    async def get_by_id(self, tenant_id: str) -> SaaSTenant | None:
        clean = tenant_id.strip()
        if not clean:
            return None
        row = await self._s.get(ControlSaasTenantRecord, clean)
        return tenant_to_domain(row) if row is not None else None

    async def find_by_slug(self, slug: str) -> SaaSTenant | None:
        clean = slug.strip().lower()
        if not clean:
            return None
        stmt = select(ControlSaasTenantRecord).where(ControlSaasTenantRecord.slug == clean)
        row = (await self._s.execute(stmt)).scalar_one_or_none()
        return tenant_to_domain(row) if row is not None else None

    async def list_all(self) -> tuple[SaaSTenant, ...]:
        stmt = select(ControlSaasTenantRecord).order_by(
            ControlSaasTenantRecord.created_at_utc.asc()
        )
        rows = (await self._s.execute(stmt)).scalars().all()
        return tuple(tenant_to_domain(r) for r in rows)

    async def save(self, tenant: SaaSTenant) -> Result[SaaSTenant, DomainError]:
        return await save_tenant_in_session(self._s, tenant)

    async def delete(self, tenant_id: str) -> Result[None, DomainError]:
        return await delete_tenant_in_session(self._s, tenant_id)


class _TxSubscriptionRepo(AppSubscriptionRepositoryPort):
    def __init__(self, session: AsyncSession) -> None:
        self._s = session

    async def get(self, *, tenant_id: str, app_slug: str) -> AppSubscription | None:
        stmt = select(ControlAppSubscriptionRecord).where(
            ControlAppSubscriptionRecord.tenant_id == tenant_id.strip(),
            ControlAppSubscriptionRecord.app_slug == app_slug.strip().lower(),
        )
        row = (await self._s.execute(stmt)).scalar_one_or_none()
        return sub_to_domain(row) if row is not None else None

    async def list_for_tenant(self, tenant_id: str) -> tuple[AppSubscription, ...]:
        stmt = (
            select(ControlAppSubscriptionRecord)
            .where(ControlAppSubscriptionRecord.tenant_id == tenant_id.strip())
            .order_by(ControlAppSubscriptionRecord.app_slug.asc())
        )
        rows = (await self._s.execute(stmt)).scalars().all()
        return tuple(sub_to_domain(r) for r in rows)

    async def save(self, subscription: AppSubscription) -> Result[AppSubscription, DomainError]:
        return await save_subscription_in_session(self._s, subscription)


class _TxMembershipRepo(MembershipRepositoryPort):
    def __init__(self, session: AsyncSession) -> None:
        self._s = session

    async def get_for_user_and_tenant(
        self, *, tenant_id: str, user_id: str
    ) -> TenantMembership | None:
        stmt = select(ControlTenantMembershipRecord).where(
            ControlTenantMembershipRecord.tenant_id == tenant_id.strip(),
            ControlTenantMembershipRecord.user_id == user_id.strip(),
        )
        row = (await self._s.execute(stmt)).scalar_one_or_none()
        return member_to_domain(row) if row is not None else None

    async def list_for_tenant(self, tenant_id: str) -> tuple[TenantMembership, ...]:
        stmt = (
            select(ControlTenantMembershipRecord)
            .where(ControlTenantMembershipRecord.tenant_id == tenant_id.strip())
            .order_by(ControlTenantMembershipRecord.created_at_utc.asc())
        )
        rows = (await self._s.execute(stmt)).scalars().all()
        return tuple(member_to_domain(r) for r in rows)

    async def count_active_for_user(self, user_id: str) -> int:
        return await count_active_memberships_in_session(self._s, user_id)

    async def save(self, membership: TenantMembership) -> Result[TenantMembership, DomainError]:
        return await save_membership_in_session(self._s, membership)

    async def delete(self, *, tenant_id: str, user_id: str) -> Result[None, DomainError]:
        return await delete_membership_in_session(self._s, tenant_id=tenant_id, user_id=user_id)


class _TxIdempotencyRepo(IdempotencyRepositoryPort):
    def __init__(self, session: AsyncSession) -> None:
        self._s = session

    async def get(
        self, *, scope_key: str, operation: str, idempotency_key: str
    ) -> IdempotencyRecord | None:
        row = await self._s.get(
            ControlIdempotencyKeyRecord, (scope_key, operation, idempotency_key)
        )
        return idem_to_domain(row) if row is not None else None

    async def save(self, record: IdempotencyRecord) -> Result[IdempotencyRecord, DomainError]:
        return await save_idempotency_in_session(self._s, record)


class _TxPromotionRepo(CellPromotionRepositoryPort):
    def __init__(self, session: AsyncSession) -> None:
        self._s = session

    async def get_latest_for_tenant(self, tenant_id: str) -> DedicatedCellExportPlan | None:
        stmt = (
            select(ControlCellPromotionRecord)
            .where(ControlCellPromotionRecord.tenant_id == tenant_id.strip())
            .order_by(ControlCellPromotionRecord.created_at_utc.desc())
            .limit(1)
        )
        row = (await self._s.execute(stmt)).scalar_one_or_none()
        return promotion_to_domain(row) if row is not None else None

    async def save(
        self, plan: DedicatedCellExportPlan
    ) -> Result[DedicatedCellExportPlan, DomainError]:
        return await save_promotion_in_session(self._s, plan)


class _SqlAlchemyControlPlaneUowScope(ControlPlaneUnitOfWorkScopePort):
    def __init__(self, uow: BaseSqlAlchemyUnitOfWork) -> None:
        self._uow = uow
        self._tenants = _TxTenantRepo(uow.session)
        self._subs = _TxSubscriptionRepo(uow.session)
        self._memberships = _TxMembershipRepo(uow.session)
        self._idempotency = _TxIdempotencyRepo(uow.session)
        self._promotions = _TxPromotionRepo(uow.session)
        self._users = SessionUserDirectoryRepository(uow.session)
        self._ext = SessionExternalIdentityRepository(uow.session)

    @property
    def tenants(self) -> SaaSTenantRepositoryPort:
        return self._tenants

    @property
    def subscriptions(self) -> AppSubscriptionRepositoryPort:
        return self._subs

    @property
    def memberships(self) -> MembershipRepositoryPort:
        return self._memberships

    @property
    def idempotency(self) -> IdempotencyRepositoryPort:
        return self._idempotency

    @property
    def promotions(self) -> CellPromotionRepositoryPort:
        return self._promotions

    @property
    def users(self) -> UserDirectoryRepositoryPort:
        return self._users

    @property
    def external_identities(self) -> ExternalIdentityRepositoryPort:
        return self._ext

    async def commit(self) -> None:
        await self._uow.commit()


class SqlAlchemyControlPlaneUnitOfWork(ControlPlaneUnitOfWorkPort):
    """Opens a single ACID SQLAlchemy session transaction for Control Plane use cases."""

    def __init__(self, *, control_plane_db: SessionProviderPort) -> None:
        self._db = control_plane_db

    @asynccontextmanager
    async def begin(self) -> AsyncIterator[ControlPlaneUnitOfWorkScopePort]:
        async with self._db.session() as session:
            uow = BaseSqlAlchemyUnitOfWork(session)
            async with uow:
                yield _SqlAlchemyControlPlaneUowScope(uow)


__all__ = ["SqlAlchemyControlPlaneUnitOfWork"]
