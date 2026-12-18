"""Use Case for unsubscribing a tenant from a SaaS app and suspending routing."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

from control_plane.domain import (
    AppSubscription,
    ShardState,
    SubscriptionStatus,
    TenantRoutingStatus,
)
from control_plane.ports import (
    AppSubscriptionRepositoryPort,
    SaaSTenantRepositoryPort,
    ShardPlacementPort,
)
from seedwork import DomainError, NotFoundError, Result, normalize_optional_utc


def _utc_clock() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class UnsubscribeAppCommand:
    """Deactivate a tenant's subscription and suspend routing for that ``app_slug``."""

    tenant_id: str
    app_slug: str


class UnsubscribeAppUseCase:
    """Marks an ``AppSubscription`` inactive and fences routing for that tenant."""

    def __init__(
        self,
        *,
        subscriptions: AppSubscriptionRepositoryPort,
        shard_placement: ShardPlacementPort,
        tenants: SaaSTenantRepositoryPort,
        clock: Callable[[], datetime] = _utc_clock,
    ) -> None:
        self._subscriptions = subscriptions
        self._placement = shard_placement
        self._tenants = tenants
        self._clock = clock

    async def execute(self, command: UnsubscribeAppCommand) -> Result[AppSubscription, DomainError]:
        clean_app = command.app_slug.strip().lower()
        existing = await self._subscriptions.get(tenant_id=command.tenant_id, app_slug=clean_app)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="SUBSCRIPTION_NOT_FOUND",
                    message=(
                        f"No subscription found for tenant '{command.tenant_id}' app '{clean_app}'."
                    ),
                )
            )
        tenant = await self._tenants.get_by_id(command.tenant_id)
        root_org = tenant.root_org_unit_id if tenant is not None else f"org_{command.tenant_id}"
        bind_res = await self._placement.bind_tenant_to_shard(
            tenant_id=command.tenant_id,
            app_slug=clean_app,
            root_org_unit_id=root_org,
            shard_id=existing.shard_id,
            tenant_status=TenantRoutingStatus.SUSPENDED,
            binding_status=ShardState.INACTIVE,
        )
        if bind_res.is_err:
            return Result.fail(bind_res.unwrap_err())
        now_res = normalize_optional_utc(self._clock(), field_name="clock")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        return await self._subscriptions.save(
            AppSubscription(
                id=existing.id,
                tenant_id=existing.tenant_id,
                app_slug=existing.app_slug,
                plan_tier=existing.plan_tier,
                shard_id=existing.shard_id,
                status=SubscriptionStatus.INACTIVE,
                created_at_utc=existing.created_at_utc,
                updated_at_utc=now_res.unwrap(),
            )
        )


__all__ = ["UnsubscribeAppCommand", "UnsubscribeAppUseCase"]
