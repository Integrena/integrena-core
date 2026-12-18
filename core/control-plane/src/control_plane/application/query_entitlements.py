"""Query Use Case implementing ``TenantEntitlementPort`` over Control Plane subscriptions."""

from __future__ import annotations

from control_plane.domain import PlanTier, SubscriptionStatus
from control_plane.ports import AppSubscriptionRepositoryPort, TenantEntitlementPort


class QueryEntitlementsUseCase(TenantEntitlementPort):
    """Implements ``TenantEntitlementPort`` directly over Control Plane subscriptions."""

    def __init__(self, *, subscriptions: AppSubscriptionRepositoryPort) -> None:
        self._subscriptions = subscriptions

    async def get_enabled_app_slugs(self, tenant_id: str) -> frozenset[str]:
        rows = await self._subscriptions.list_for_tenant(tenant_id)
        return frozenset(r.app_slug for r in rows if r.status is SubscriptionStatus.ACTIVE)

    async def is_app_enabled(self, *, tenant_id: str, app_slug: str) -> bool:
        sub = await self._subscriptions.get(
            tenant_id=tenant_id,
            app_slug=app_slug.strip().lower(),
        )
        return sub is not None and sub.status is SubscriptionStatus.ACTIVE

    async def get_plan_tier(self, *, tenant_id: str, app_slug: str) -> PlanTier | None:
        sub = await self._subscriptions.get(
            tenant_id=tenant_id,
            app_slug=app_slug.strip().lower(),
        )
        if sub is None or sub.status is not SubscriptionStatus.ACTIVE:
            return None
        return sub.plan_tier


__all__ = ["QueryEntitlementsUseCase"]
