"""Typed in-memory atomic Unit of Work fake with full snapshot rollback."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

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
from control_plane.testing.fakes import (
    InMemoryAppSubscriptionRepository,
    InMemoryCellPromotionRepository,
    InMemoryIdempotencyRepository,
    InMemoryMembershipRepository,
    InMemorySaaSTenantRepository,
)
from identity.domain import ExternalIdentityLink, UserIdentity
from identity.ports import ExternalIdentityRepositoryPort, UserDirectoryRepositoryPort
from identity.testing import InMemoryExternalIdentityRepository, InMemoryUserDirectoryRepository
from seedwork import DomainEvent


class _InMemoryControlPlaneUowScope(ControlPlaneUnitOfWorkScopePort):
    def __init__(
        self,
        *,
        tenants: InMemorySaaSTenantRepository,
        subscriptions: InMemoryAppSubscriptionRepository,
        memberships: InMemoryMembershipRepository,
        idempotency: InMemoryIdempotencyRepository,
        promotions: InMemoryCellPromotionRepository,
        users: InMemoryUserDirectoryRepository,
        external_identities: InMemoryExternalIdentityRepository,
    ) -> None:
        self._tenants = tenants
        self._subs = subscriptions
        self._memberships = memberships
        self._idempotency = idempotency
        self._promotions = promotions
        self._users = users
        self._ext = external_identities
        self._committed = False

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
        self._committed = True

    @property
    def committed(self) -> bool:
        return self._committed


class InMemoryControlPlaneUnitOfWork(ControlPlaneUnitOfWorkPort):
    """Restores all Control Plane & identity in-memory tables if exit occurs without commit."""

    def __init__(
        self,
        *,
        tenants: InMemorySaaSTenantRepository | None = None,
        subscriptions: InMemoryAppSubscriptionRepository | None = None,
        memberships: InMemoryMembershipRepository | None = None,
        idempotency: InMemoryIdempotencyRepository | None = None,
        promotions: InMemoryCellPromotionRepository | None = None,
        users: InMemoryUserDirectoryRepository | None = None,
        external_identities: InMemoryExternalIdentityRepository | None = None,
    ) -> None:
        self._tenants = tenants or InMemorySaaSTenantRepository()
        self._subs = subscriptions or InMemoryAppSubscriptionRepository()
        self._memberships = memberships or InMemoryMembershipRepository()
        self._idempotency = idempotency or InMemoryIdempotencyRepository()
        self._promotions = promotions or InMemoryCellPromotionRepository()
        self._users = users or InMemoryUserDirectoryRepository()
        self._ext = external_identities or InMemoryExternalIdentityRepository()

    @asynccontextmanager
    async def begin(self) -> AsyncIterator[ControlPlaneUnitOfWorkScopePort]:
        tenants_snap = dict(self._tenants.tenants)
        subs_snap = dict(self._subs.subs)
        members_snap = dict(self._memberships.memberships)
        idem_snap = dict(self._idempotency.records)
        promo_snap = {k: list(v) for k, v in self._promotions.plans_by_tenant.items()}
        users_snap = dict(self._users.users_by_id)
        outbox_snap = list(self._users.outbox_events)
        links_snap = list(self._ext.links)

        scope = _InMemoryControlPlaneUowScope(
            tenants=self._tenants,
            subscriptions=self._subs,
            memberships=self._memberships,
            idempotency=self._idempotency,
            promotions=self._promotions,
            users=self._users,
            external_identities=self._ext,
        )
        try:
            yield scope
        except BaseException:
            self._restore(
                tenants_snap,
                subs_snap,
                members_snap,
                idem_snap,
                promo_snap,
                users_snap,
                outbox_snap,
                links_snap,
            )
            raise
        if not scope.committed:
            self._restore(
                tenants_snap,
                subs_snap,
                members_snap,
                idem_snap,
                promo_snap,
                users_snap,
                outbox_snap,
                links_snap,
            )

    def _restore(
        self,
        tenants_snap: dict[str, SaaSTenant],
        subs_snap: dict[tuple[str, str], AppSubscription],
        members_snap: dict[tuple[str, str], TenantMembership],
        idem_snap: dict[tuple[str, str, str], IdempotencyRecord],
        promo_snap: dict[str, list[DedicatedCellExportPlan]],
        users_snap: dict[str, UserIdentity],
        outbox_snap: list[DomainEvent],
        links_snap: list[ExternalIdentityLink],
    ) -> None:
        self._tenants.tenants = tenants_snap
        self._subs.subs = subs_snap
        self._memberships.memberships = members_snap
        self._idempotency.records = idem_snap
        self._promotions.plans_by_tenant = promo_snap
        self._users.users_by_id = users_snap
        self._users.outbox_events = outbox_snap
        self._ext.links = links_snap


__all__ = ["InMemoryControlPlaneUnitOfWork"]
