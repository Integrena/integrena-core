"""Use Case for subscribing a tenant to a SaaS app tier and binding its Data Plane shard."""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

from control_plane.domain import (
    AppSubscription,
    ControlPlaneIdPrefix,
    PlanTier,
    ShardPlacementStrategy,
    ShardState,
    SubscriptionStatus,
    TenantLifecycleStatus,
    TenantRoutingStatus,
)
from control_plane.ports import (
    AppCatalogRepositoryPort,
    AppSubscriptionRepositoryPort,
    SaaSTenantRepositoryPort,
    ShardPlacementPort,
)
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    ValidationError,
    generate_id,
    normalize_optional_utc,
)


def _utc_clock() -> datetime:
    return datetime.now(UTC)


def _pooled_shard_index(tenant_id: str, app_slug: str, shard_count: int) -> int:
    digest = hashlib.sha256(f"{tenant_id}:{app_slug}".encode()).digest()
    return int.from_bytes(digest[:4], "big") % shard_count


@dataclass(frozen=True)
class SubscribeAppCommand:
    """Subscribe a SaaS tenant to an application tier and bind its Data Plane shard."""

    tenant_id: str
    app_slug: str
    plan_tier: PlanTier
    dedicated_shard_id: str | None = None


class SubscribeAppUseCase:
    """Places Free/Standard tenants across pooled shards; Enterprise on dedicated shards."""

    def __init__(
        self,
        *,
        apps: AppCatalogRepositoryPort,
        tenants: SaaSTenantRepositoryPort,
        subscriptions: AppSubscriptionRepositoryPort,
        shard_placement: ShardPlacementPort,
        clock: Callable[[], datetime] = _utc_clock,
    ) -> None:
        self._apps = apps
        self._tenants = tenants
        self._subscriptions = subscriptions
        self._placement = shard_placement
        self._clock = clock

    async def execute(self, command: SubscribeAppCommand) -> Result[AppSubscription, DomainError]:
        clean_app = command.app_slug.strip().lower()
        tenant = await self._tenants.get_by_id(command.tenant_id)
        if tenant is None:
            return Result.fail(
                NotFoundError(
                    code="TENANT_NOT_FOUND", message=f"Tenant '{command.tenant_id}' not found."
                )
            )
        if tenant.lifecycle_status is not TenantLifecycleStatus.ACTIVE:
            return Result.fail(
                ConflictError(
                    code="TENANT_NOT_ACTIVE",
                    message=f"Tenant '{tenant.tenant_id}' is '{tenant.lifecycle_status.value}'.",
                )
            )

        app_spec = await self._apps.get_by_slug(clean_app)
        if app_spec is None or not app_spec.is_active:
            return Result.fail(
                NotFoundError(
                    code="APP_NOT_AVAILABLE",
                    message=f"SaaS app '{clean_app}' is not active in Control Plane catalog.",
                )
            )
        if app_spec.dedicated_only and command.plan_tier is not PlanTier.ENTERPRISE:
            return Result.fail(
                ValidationError(
                    code="DEDICATED_TIER_REQUIRED",
                    message=f"App '{clean_app}' requires Enterprise dedicated shard placement.",
                )
            )

        existing = await self._subscriptions.get(tenant_id=tenant.tenant_id, app_slug=clean_app)
        target_shard_res = await self._select_target_shard(
            tenant_id=tenant.tenant_id,
            app_slug=clean_app,
            plan_tier=command.plan_tier,
            dedicated_shard_id=command.dedicated_shard_id,
            existing=existing,
        )
        if target_shard_res.is_err:
            return Result.fail(target_shard_res.unwrap_err())
        target_shard_id = target_shard_res.unwrap()

        bind_res = await self._placement.bind_tenant_to_shard(
            tenant_id=tenant.tenant_id,
            app_slug=clean_app,
            root_org_unit_id=tenant.root_org_unit_id,
            shard_id=target_shard_id,
            tenant_status=TenantRoutingStatus.ACTIVE,
            binding_status=ShardState.ACTIVE,
        )
        if bind_res.is_err:
            return Result.fail(bind_res.unwrap_err())

        now_res = normalize_optional_utc(self._clock(), field_name="clock")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now_utc = now_res.unwrap()

        sub = AppSubscription(
            id=existing.id
            if existing is not None
            else generate_id(ControlPlaneIdPrefix.SUBSCRIPTION.value),
            tenant_id=tenant.tenant_id,
            app_slug=clean_app,
            plan_tier=command.plan_tier,
            shard_id=target_shard_id,
            status=SubscriptionStatus.ACTIVE,
            created_at_utc=existing.created_at_utc if existing is not None else now_utc,
            updated_at_utc=now_utc,
        )
        return await self._subscriptions.save(sub)

    async def _select_target_shard(
        self,
        *,
        tenant_id: str,
        app_slug: str,
        plan_tier: PlanTier,
        dedicated_shard_id: str | None,
        existing: AppSubscription | None,
    ) -> Result[str, DomainError]:
        if plan_tier is PlanTier.ENTERPRISE:
            clean_dedicated = dedicated_shard_id.strip() if dedicated_shard_id else ""
            if not clean_dedicated:
                return Result.fail(
                    ValidationError(
                        code="DEDICATED_SHARD_REQUIRED",
                        message="Enterprise subscriptions must specify a registered dedicated_shard_id.",
                    )
                )
            shard = await self._placement.get_shard(clean_dedicated)
            if shard is None or shard.status not in (ShardState.ACTIVE, ShardState.REPLICATING):
                return Result.fail(
                    NotFoundError(
                        code="DEDICATED_SHARD_UNAVAILABLE",
                        message=f"Dedicated shard '{clean_dedicated}' is not registered or active.",
                    )
                )
            return Result.ok(shard.shard_id)

        if dedicated_shard_id is not None and dedicated_shard_id.strip():
            return Result.fail(
                ValidationError(
                    code="DEDICATED_SHARD_REQUIRES_ENTERPRISE",
                    message="dedicated_shard_id may only be specified for Enterprise tier.",
                )
            )

        if existing is not None and existing.plan_tier is not PlanTier.ENTERPRISE:
            existing_shard = await self._placement.get_shard(existing.shard_id)
            if existing_shard is not None and existing_shard.status in (
                ShardState.ACTIVE,
                ShardState.REPLICATING,
            ):
                return Result.ok(existing_shard.shard_id)

        all_shards = await self._placement.list_shards()
        active_shards = sorted(
            (s for s in all_shards if s.status in (ShardState.ACTIVE, ShardState.REPLICATING)),
            key=lambda s: s.shard_id,
        )
        # Keep TENANT_REGISTRY dedicated shards isolated whenever pooled VIRTUAL_BUCKET shards exist.
        bucket_pooled = [
            s for s in active_shards if s.routing_strategy is ShardPlacementStrategy.VIRTUAL_BUCKET
        ]
        pool = bucket_pooled if bucket_pooled else active_shards
        if not pool:
            return Result.fail(
                NotFoundError(
                    code="NO_ACTIVE_POOLED_SHARDS",
                    message="No active or replicating Data Plane shards are registered.",
                )
            )
        chosen = pool[_pooled_shard_index(tenant_id, app_slug, len(pool))]
        return Result.ok(chosen.shard_id)


__all__ = ["SubscribeAppCommand", "SubscribeAppUseCase"]
