"""Pure immutable domain models and DTOs for Multi-Tenant SaaS Control Plane."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from control_plane.domain.constants import (
    PlanTier,
    PromotionState,
    ShardPlacementStrategy,
    ShardState,
    SubscriptionStatus,
    TenantLifecycleStatus,
)


@dataclass(frozen=True)
class SaasAppSpec:
    """Registered multi-tenant SaaS application entry in ``control_apps``."""

    app_slug: str
    display_name: str
    is_active: bool = True
    dedicated_only: bool = False


@dataclass(frozen=True)
class SaaSTenant:
    """Control Plane commercial tenant record stored in ``control_saas_tenants``."""

    tenant_id: str
    name: str
    slug: str
    plan_tier: PlanTier
    root_org_unit_id: str
    lifecycle_status: TenantLifecycleStatus
    idp_issuer: str | None
    idp_realm_name: str | None
    created_at_utc: datetime
    updated_at_utc: datetime

    @property
    def has_isolated_realm(self) -> bool:
        """True when this tenant owns an isolated Enterprise IdP realm/organization."""
        return bool(self.idp_realm_name and self.idp_realm_name.strip())


@dataclass(frozen=True)
class AppSubscription:
    """Per-tenant subscription to one SaaS application product + shard assignment."""

    id: str
    tenant_id: str
    app_slug: str
    plan_tier: PlanTier
    shard_id: str
    status: SubscriptionStatus
    created_at_utc: datetime
    updated_at_utc: datetime


@dataclass(frozen=True)
class TenantMembership:
    """Authorization/directory binding associating a ``UserIdentity`` with a ``SaaSTenant``."""

    id: str
    tenant_id: str
    user_id: str
    role_code: str
    is_active: bool
    created_at_utc: datetime
    updated_at_utc: datetime


@dataclass(frozen=True)
class ShardRegistrationSpec:
    """Registered PostgreSQL Data Plane shard endpoint."""

    shard_id: str
    shard_name: str
    writer_dsn: str
    reader_dsn: str
    routing_strategy: ShardPlacementStrategy
    status: ShardState
    created_at_utc: datetime
    updated_at_utc: datetime


@dataclass(frozen=True)
class BucketRangeSpec:
    """Contiguous virtual bucket range assigned to one pooled shard for an ``app_slug``."""

    assignment_id: str
    app_slug: str
    bucket_start: int
    bucket_end: int
    shard_id: str


@dataclass(frozen=True)
class DedicatedCellExportPlan:
    """Recorded cutover plan transitioning a multi-tenant tenant to an isolated Dedicated Cell."""

    id: str
    tenant_id: str
    target_cell_name: str
    state: PromotionState
    cutover_earliest_at_utc: datetime
    created_at_utc: datetime
    updated_at_utc: datetime


@dataclass(frozen=True)
class IdempotencyRecord:
    """Durable HTTP/Saga idempotency record with strict payload hash binding."""

    scope_key: str
    operation: str
    idempotency_key: str
    request_payload_sha256: str
    response_json: str
    created_at_utc: datetime


__all__ = [
    "AppSubscription",
    "BucketRangeSpec",
    "DedicatedCellExportPlan",
    "IdempotencyRecord",
    "SaaSTenant",
    "SaasAppSpec",
    "ShardRegistrationSpec",
    "TenantMembership",
]
