"""Pure domain constants and enumerations for Multi-Tenant SaaS Control Plane."""

from __future__ import annotations

from enum import StrEnum


class ControlPlaneIdPrefix(StrEnum):
    """Canonical ID prefixes passed to ``seedwork.generate_id`` (no trailing underscore)."""

    TENANT = "tnt"
    SUBSCRIPTION = "sub"
    MEMBERSHIP = "mbr"
    EXPORT_PLAN = "exp"


class PlanTier(StrEnum):
    """Supported commercial SaaS tiers determining pooled vs dedicated shard placement."""

    FREE = "free"
    STANDARD = "standard"
    ENTERPRISE = "enterprise"


class SubscriptionStatus(StrEnum):
    """Lifecycle state of a tenant subscription to an app slug."""

    ACTIVE = "active"
    INACTIVE = "inactive"


class TenantLifecycleStatus(StrEnum):
    """Saga-safe tenant provisioning & operational lifecycle status."""

    PROVISIONING = "provisioning"
    ACTIVE = "active"
    SUSPENDED = "suspended"
    FAILED = "failed"


class PromotionState(StrEnum):
    """Dedicated Cell promotion cutover workflow stages."""

    INITIATED = "initiated"
    FREEZING = "freezing"
    EXPORT_READY = "export_ready"
    COMPLETED = "completed"


class ShardPlacementStrategy(StrEnum):
    """Hexagonal mirror of physical shard routing strategies."""

    TENANT_REGISTRY = "tenant_registry"
    VIRTUAL_BUCKET = "virtual_bucket"


class ShardState(StrEnum):
    """Operational availability of a registered Data Plane PostgreSQL shard."""

    ACTIVE = "active"
    REPLICATING = "replicating"
    WRITE_FENCED = "write_fenced"
    INACTIVE = "inactive"


class TenantRoutingStatus(StrEnum):
    """Per-tenant Data Plane routing state in the shard directory."""

    ACTIVE = "active"
    SUSPENDED = "suspended"
    EXPORTING = "exporting"


class ControlPlaneCapability(StrEnum):
    """Capability codes enforced across Control Plane FastAPI routes."""

    PLATFORM_ADMIN = "platform:control:admin"
    SHARDS_READ = "control:shards:read"
    SHARDS_WRITE = "control:shards:write"
    TENANTS_READ = "control:tenants:read"
    TENANTS_WRITE = "control:tenants:write"
    SUBSCRIPTIONS_WRITE = "control:subscriptions:write"
    USERS_MANAGE = "control:users:manage"


VIRTUAL_BUCKET_RING_MAX = 4095
DEFAULT_RESOLVER_TTL_SECONDS = 300
CONTROL_IDEMPOTENCY_SCOPE = "control"

__all__ = [
    "CONTROL_IDEMPOTENCY_SCOPE",
    "DEFAULT_RESOLVER_TTL_SECONDS",
    "VIRTUAL_BUCKET_RING_MAX",
    "ControlPlaneCapability",
    "ControlPlaneIdPrefix",
    "PlanTier",
    "PromotionState",
    "ShardPlacementStrategy",
    "ShardState",
    "SubscriptionStatus",
    "TenantLifecycleStatus",
    "TenantRoutingStatus",
]
