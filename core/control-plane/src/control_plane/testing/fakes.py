"""Typed in-memory fakes for Control Plane persistence & sharding ports (zero MagicMock/AsyncMock)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime

from control_plane.domain import (
    AppSubscription,
    BucketRangeSpec,
    DedicatedCellExportPlan,
    IdempotencyRecord,
    SaasAppSpec,
    SaaSTenant,
    ShardPlacementStrategy,
    ShardRegistrationSpec,
    ShardState,
    TenantMembership,
    TenantRoutingStatus,
)
from control_plane.ports import (
    AppCatalogRepositoryPort,
    AppSubscriptionRepositoryPort,
    CellPromotionRepositoryPort,
    IdempotencyRepositoryPort,
    MembershipRepositoryPort,
    SaaSTenantRepositoryPort,
    ShardPlacementPort,
)
from seedwork import ConflictError, DomainError, NotFoundError, Result, TransientError


class InMemoryAppCatalogRepository(AppCatalogRepositoryPort):
    def __init__(self) -> None:
        self.apps: dict[str, SaasAppSpec] = {}

    async def get_by_slug(self, app_slug: str) -> SaasAppSpec | None:
        return self.apps.get(app_slug.strip().lower())

    async def save(self, app: SaasAppSpec) -> Result[SaasAppSpec, DomainError]:
        self.apps[app.app_slug] = app
        return Result.ok(app)


class InMemorySaaSTenantRepository(SaaSTenantRepositoryPort):
    def __init__(self) -> None:
        self.tenants: dict[str, SaaSTenant] = {}

    async def get_by_id(self, tenant_id: str) -> SaaSTenant | None:
        return self.tenants.get(tenant_id.strip())

    async def find_by_slug(self, slug: str) -> SaaSTenant | None:
        clean = slug.strip().lower()
        return next((t for t in self.tenants.values() if t.slug == clean), None)

    async def list_all(self) -> tuple[SaaSTenant, ...]:
        return tuple(sorted(self.tenants.values(), key=lambda t: t.created_at_utc))

    async def save(self, tenant: SaaSTenant) -> Result[SaaSTenant, DomainError]:
        for existing in self.tenants.values():
            if existing.slug == tenant.slug and existing.tenant_id != tenant.tenant_id:
                return Result.fail(
                    ConflictError(code="TENANT_SLUG_CONFLICT", message="Slug exists.")
                )
        self.tenants[tenant.tenant_id] = tenant
        return Result.ok(tenant)

    async def delete(self, tenant_id: str) -> Result[None, DomainError]:
        if self.tenants.pop(tenant_id.strip(), None) is None:
            return Result.fail(NotFoundError(code="TENANT_NOT_FOUND", message="Tenant not found."))
        return Result.ok(None)


class InMemoryAppSubscriptionRepository(AppSubscriptionRepositoryPort):
    def __init__(self) -> None:
        self.subs: dict[tuple[str, str], AppSubscription] = {}

    async def get(self, *, tenant_id: str, app_slug: str) -> AppSubscription | None:
        return self.subs.get((tenant_id.strip(), app_slug.strip().lower()))

    async def list_for_tenant(self, tenant_id: str) -> tuple[AppSubscription, ...]:
        clean = tenant_id.strip()
        return tuple(s for (tid, _), s in sorted(self.subs.items()) if tid == clean)

    async def save(self, subscription: AppSubscription) -> Result[AppSubscription, DomainError]:
        self.subs[(subscription.tenant_id, subscription.app_slug)] = subscription
        return Result.ok(subscription)


class InMemoryMembershipRepository(MembershipRepositoryPort):
    def __init__(self) -> None:
        self.memberships: dict[tuple[str, str], TenantMembership] = {}

    async def get_for_user_and_tenant(
        self, *, tenant_id: str, user_id: str
    ) -> TenantMembership | None:
        return self.memberships.get((tenant_id.strip(), user_id.strip()))

    async def list_for_tenant(self, tenant_id: str) -> tuple[TenantMembership, ...]:
        clean = tenant_id.strip()
        return tuple(m for (tid, _), m in self.memberships.items() if tid == clean)

    async def count_active_for_user(self, user_id: str) -> int:
        clean = user_id.strip()
        return sum(1 for (_, uid), m in self.memberships.items() if uid == clean and m.is_active)

    async def save(self, membership: TenantMembership) -> Result[TenantMembership, DomainError]:
        self.memberships[(membership.tenant_id, membership.user_id)] = membership
        return Result.ok(membership)

    async def delete(self, *, tenant_id: str, user_id: str) -> Result[None, DomainError]:
        if self.memberships.pop((tenant_id.strip(), user_id.strip()), None) is None:
            return Result.fail(
                NotFoundError(code="MEMBERSHIP_NOT_FOUND", message="Membership not found.")
            )
        return Result.ok(None)


class FailNextMembershipRepository(InMemoryMembershipRepository):
    """Typed fake triggering a deterministic DB failure on next save for saga compensation tests."""

    def __init__(self, *, fail_once: bool = True) -> None:
        super().__init__()
        self.fail_once = fail_once

    async def save(self, membership: TenantMembership) -> Result[TenantMembership, DomainError]:
        if self.fail_once:
            self.fail_once = False
            return Result.fail(
                TransientError(code="SIMULATED_DB_FAILURE", message="Simulated DB write error.")
            )
        return await super().save(membership)


class InMemoryIdempotencyRepository(IdempotencyRepositoryPort):
    def __init__(self) -> None:
        self.records: dict[tuple[str, str, str], IdempotencyRecord] = {}

    async def get(
        self, *, scope_key: str, operation: str, idempotency_key: str
    ) -> IdempotencyRecord | None:
        return self.records.get((scope_key, operation, idempotency_key))

    async def save(self, record: IdempotencyRecord) -> Result[IdempotencyRecord, DomainError]:
        self.records[(record.scope_key, record.operation, record.idempotency_key)] = record
        return Result.ok(record)


class InMemoryCellPromotionRepository(CellPromotionRepositoryPort):
    def __init__(self) -> None:
        self.plans_by_tenant: dict[str, list[DedicatedCellExportPlan]] = {}

    async def get_latest_for_tenant(self, tenant_id: str) -> DedicatedCellExportPlan | None:
        items = self.plans_by_tenant.get(tenant_id.strip(), [])
        return items[-1] if items else None

    async def save(
        self, plan: DedicatedCellExportPlan
    ) -> Result[DedicatedCellExportPlan, DomainError]:
        items = self.plans_by_tenant.setdefault(plan.tenant_id, [])
        for idx, existing in enumerate(items):
            if existing.id == plan.id:
                items[idx] = plan
                return Result.ok(plan)
        items.append(plan)
        return Result.ok(plan)


class InMemoryShardPlacementAdapter(ShardPlacementPort):
    def __init__(self) -> None:
        self.shards: dict[str, ShardRegistrationSpec] = {}
        self.buckets: dict[str, tuple[BucketRangeSpec, ...]] = {}
        self.bindings: dict[tuple[str, str], tuple[str, TenantRoutingStatus, ShardState]] = {}

    async def register_shard(
        self,
        *,
        shard_id: str,
        shard_name: str,
        writer_dsn: str,
        reader_dsn: str,
        routing_strategy: ShardPlacementStrategy,
        status: ShardState,
    ) -> Result[ShardRegistrationSpec, DomainError]:
        now = datetime.now(UTC)
        spec = ShardRegistrationSpec(
            shard_id=shard_id,
            shard_name=shard_name,
            writer_dsn=writer_dsn,
            reader_dsn=reader_dsn,
            routing_strategy=routing_strategy,
            status=status,
            created_at_utc=now,
            updated_at_utc=now,
        )
        self.shards[shard_id] = spec
        return Result.ok(spec)

    async def get_shard(self, shard_id: str) -> ShardRegistrationSpec | None:
        return self.shards.get(shard_id.strip())

    async def list_shards(self) -> tuple[ShardRegistrationSpec, ...]:
        return tuple(sorted(self.shards.values(), key=lambda s: s.shard_id))

    async def assign_virtual_buckets(
        self,
        *,
        app_slug: str,
        ranges: Sequence[BucketRangeSpec],
    ) -> Result[tuple[BucketRangeSpec, ...], DomainError]:
        frozen = tuple(ranges)
        self.buckets[app_slug.strip().lower()] = frozen
        return Result.ok(frozen)

    async def bind_tenant_to_shard(
        self,
        *,
        tenant_id: str,
        app_slug: str,
        root_org_unit_id: str,
        shard_id: str,
        tenant_status: TenantRoutingStatus = TenantRoutingStatus.ACTIVE,
        binding_status: ShardState = ShardState.ACTIVE,
    ) -> Result[None, DomainError]:
        del root_org_unit_id
        self.bindings[(tenant_id, app_slug)] = (shard_id, tenant_status, binding_status)
        return Result.ok(None)

    async def update_tenant_routing_state(
        self,
        *,
        tenant_id: str,
        tenant_status: TenantRoutingStatus,
        binding_status: ShardState,
    ) -> Result[None, DomainError]:
        for (tid, app_slug), (shard_id, _, _) in list(self.bindings.items()):
            if tid == tenant_id:
                self.bindings[(tid, app_slug)] = (shard_id, tenant_status, binding_status)
        return Result.ok(None)


__all__ = [
    "FailNextMembershipRepository",
    "InMemoryAppCatalogRepository",
    "InMemoryAppSubscriptionRepository",
    "InMemoryCellPromotionRepository",
    "InMemoryIdempotencyRepository",
    "InMemoryMembershipRepository",
    "InMemorySaaSTenantRepository",
    "InMemoryShardPlacementAdapter",
]
