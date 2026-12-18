"""Hexagonal Outbound Query Port exposing active SaaS tenant entitlements."""

from __future__ import annotations

from typing import Protocol

from control_plane.domain import PlanTier


class TenantEntitlementPort(Protocol):
    """Read-only entitlement contract consumed by SaaS gateways without coupling to repos."""

    async def get_enabled_app_slugs(self, tenant_id: str) -> frozenset[str]: ...

    async def is_app_enabled(self, *, tenant_id: str, app_slug: str) -> bool: ...

    async def get_plan_tier(self, *, tenant_id: str, app_slug: str) -> PlanTier | None: ...


__all__ = ["TenantEntitlementPort"]
