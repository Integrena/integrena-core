"""Hexagonal Outbound Persistence Ports for Control Plane SaaS tables."""

from __future__ import annotations

from contextlib import AbstractAsyncContextManager
from typing import Protocol

from control_plane.domain import (
    AppSubscription,
    DedicatedCellExportPlan,
    IdempotencyRecord,
    SaasAppSpec,
    SaaSTenant,
    TenantMembership,
)
from identity.ports import ExternalIdentityRepositoryPort, UserDirectoryRepositoryPort
from seedwork import DomainError, Result


class AppCatalogRepositoryPort(Protocol):
    """Catalog of registered multi-tenant SaaS products."""

    async def get_by_slug(self, app_slug: str) -> SaasAppSpec | None: ...

    async def save(self, app: SaasAppSpec) -> Result[SaasAppSpec, DomainError]: ...


class SaaSTenantRepositoryPort(Protocol):
    """Persistence contract for ``control_saas_tenants``."""

    async def get_by_id(self, tenant_id: str) -> SaaSTenant | None: ...

    async def find_by_slug(self, slug: str) -> SaaSTenant | None: ...

    async def list_all(self) -> tuple[SaaSTenant, ...]: ...

    async def save(self, tenant: SaaSTenant) -> Result[SaaSTenant, DomainError]: ...

    async def delete(self, tenant_id: str) -> Result[None, DomainError]: ...


class AppSubscriptionRepositoryPort(Protocol):
    """Persistence contract for ``control_app_subscriptions``."""

    async def get(self, *, tenant_id: str, app_slug: str) -> AppSubscription | None: ...

    async def list_for_tenant(self, tenant_id: str) -> tuple[AppSubscription, ...]: ...

    async def save(self, subscription: AppSubscription) -> Result[AppSubscription, DomainError]: ...


class MembershipRepositoryPort(Protocol):
    """Persistence contract for ``control_tenant_memberships``."""

    async def get_for_user_and_tenant(
        self, *, tenant_id: str, user_id: str
    ) -> TenantMembership | None: ...

    async def list_for_tenant(self, tenant_id: str) -> tuple[TenantMembership, ...]: ...

    async def count_active_for_user(self, user_id: str) -> int: ...

    async def save(self, membership: TenantMembership) -> Result[TenantMembership, DomainError]: ...

    async def delete(self, *, tenant_id: str, user_id: str) -> Result[None, DomainError]: ...


class IdempotencyRepositoryPort(Protocol):
    """Persistence contract for ``control_idempotency_keys``."""

    async def get(
        self, *, scope_key: str, operation: str, idempotency_key: str
    ) -> IdempotencyRecord | None: ...

    async def save(self, record: IdempotencyRecord) -> Result[IdempotencyRecord, DomainError]: ...


class CellPromotionRepositoryPort(Protocol):
    """Persistence contract for ``control_cell_promotions``."""

    async def get_latest_for_tenant(self, tenant_id: str) -> DedicatedCellExportPlan | None: ...

    async def save(
        self, plan: DedicatedCellExportPlan
    ) -> Result[DedicatedCellExportPlan, DomainError]: ...


class ControlPlaneUnitOfWorkScopePort(Protocol):
    """Single ACID database transaction exposing Control Plane + directory repositories."""

    @property
    def tenants(self) -> SaaSTenantRepositoryPort: ...

    @property
    def subscriptions(self) -> AppSubscriptionRepositoryPort: ...

    @property
    def memberships(self) -> MembershipRepositoryPort: ...

    @property
    def idempotency(self) -> IdempotencyRepositoryPort: ...

    @property
    def promotions(self) -> CellPromotionRepositoryPort: ...

    @property
    def users(self) -> UserDirectoryRepositoryPort: ...

    @property
    def external_identities(self) -> ExternalIdentityRepositoryPort: ...

    async def commit(self) -> None: ...


class ControlPlaneUnitOfWorkPort(Protocol):
    """Factory opening atomic multi-table Control Plane database transactions."""

    def begin(self) -> AbstractAsyncContextManager[ControlPlaneUnitOfWorkScopePort]: ...


__all__ = [
    "AppCatalogRepositoryPort",
    "AppSubscriptionRepositoryPort",
    "CellPromotionRepositoryPort",
    "ControlPlaneUnitOfWorkPort",
    "ControlPlaneUnitOfWorkScopePort",
    "IdempotencyRepositoryPort",
    "MembershipRepositoryPort",
    "SaaSTenantRepositoryPort",
]
