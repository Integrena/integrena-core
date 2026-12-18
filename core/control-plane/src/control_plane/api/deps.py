"""FastAPI DI runtime state, capability catalog, idempotency header parser, and IDOR guards."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

from fastapi import Request

from authz import CapabilityDescriptor, merge_capability_catalog
from control_plane.domain import ControlPlaneCapability
from control_plane.ports import (
    AppCatalogRepositoryPort,
    AppSubscriptionRepositoryPort,
    CellPromotionRepositoryPort,
    ControlPlaneUnitOfWorkPort,
    IdempotencyRepositoryPort,
    MembershipRepositoryPort,
    SaaSTenantRepositoryPort,
    ShardPlacementPort,
)
from http_api import (
    AuthenticatedOperator,
    RequireCapability,
    raise_http_for_domain_error,
    require_module_state,
)
from identity.application import ResolveHomeRealmUseCase
from identity.ports import (
    ExternalIdentityRepositoryPort,
    IdentityProviderAdminPort,
    UserDirectoryRepositoryPort,
)
from seedwork import AuthorizationError, ValidationError


def _utc_clock() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class ControlPlaneRuntime:
    """Strongly-typed Control Plane DI container bound to ``app.state.api_host``."""

    apps: AppCatalogRepositoryPort
    tenants: SaaSTenantRepositoryPort
    subscriptions: AppSubscriptionRepositoryPort
    memberships: MembershipRepositoryPort
    idempotency: IdempotencyRepositoryPort
    promotions: CellPromotionRepositoryPort
    uow: ControlPlaneUnitOfWorkPort
    shard_placement: ShardPlacementPort
    users: UserDirectoryRepositoryPort
    external_identities: ExternalIdentityRepositoryPort
    idp_admin: IdentityProviderAdminPort
    hrd_use_case: ResolveHomeRealmUseCase
    cache_invalidator: Callable[[str], None] | None = None
    clock: Callable[[], datetime] = _utc_clock


CONTROL_PLANE_CAPABILITY_DESCRIPTORS: tuple[CapabilityDescriptor, ...] = (
    CapabilityDescriptor(
        code=ControlPlaneCapability.PLATFORM_ADMIN.value,
        display_name="Control Plane Platform Administrator",
        description="Global cross-tenant administration over SaaS Control Plane resources.",
        is_sensitive=True,
    ),
    CapabilityDescriptor(
        code=ControlPlaneCapability.SHARDS_READ.value,
        display_name="Read Shards",
        description="Inspect registered Data Plane shards.",
    ),
    CapabilityDescriptor(
        code=ControlPlaneCapability.SHARDS_WRITE.value,
        display_name="Manage Shards",
        description="Register shards and assign virtual bucket rings.",
        is_sensitive=True,
    ),
    CapabilityDescriptor(
        code=ControlPlaneCapability.TENANTS_READ.value,
        display_name="Read Tenants",
        description="Inspect Control Plane tenant directory and promotion plans.",
    ),
    CapabilityDescriptor(
        code=ControlPlaneCapability.TENANTS_WRITE.value,
        display_name="Manage Tenants",
        description="Provision, update, suspend, delete, or promote tenants.",
        is_sensitive=True,
    ),
    CapabilityDescriptor(
        code=ControlPlaneCapability.SUBSCRIPTIONS_WRITE.value,
        display_name="Manage Subscriptions",
        description="Subscribe or unsubscribe tenant app tiers and inspect entitlements.",
        is_sensitive=True,
    ),
    CapabilityDescriptor(
        code=ControlPlaneCapability.USERS_MANAGE.value,
        display_name="Manage Tenant Users",
        description="Invite, suspend, list, or remove tenant user memberships.",
        is_sensitive=True,
    ),
)


def build_control_plane_capability_catalog() -> Mapping[str, CapabilityDescriptor]:
    """Merge Control Plane capabilities with core Platform Operations capabilities."""
    return merge_capability_catalog(CONTROL_PLANE_CAPABILITY_DESCRIPTORS)


def require_control_plane_runtime(request: Request) -> ControlPlaneRuntime:
    """Resolve ``ControlPlaneRuntime`` from ``app.state.api_host`` or fail closed with HTTP 503."""
    return require_module_state(request, "control_plane", ControlPlaneRuntime)


def require_idempotency_key(request: Request) -> str:
    """Require a non-empty ``X-Idempotency-Key`` HTTP header."""
    raw = (request.headers.get("x-idempotency-key") or "").strip()
    if not raw or len(raw) > 255:
        raise_http_for_domain_error(
            ValidationError(
                code="MISSING_IDEMPOTENCY_KEY",
                message="X-Idempotency-Key header is required (1..255 chars).",
            )
        )
    return raw


async def is_platform_operator(request: Request, operator: AuthenticatedOperator) -> bool:
    """Return True strictly when caller is unscoped and holds ``PLATFORM_ADMIN`` in PDP."""
    if operator.tenant_id is not None:
        return False
    platform_op = await RequireCapability(
        ControlPlaneCapability.PLATFORM_ADMIN.value,
        resource_type="control_platform",
    ).evaluate(request)
    return platform_op.tenant_id is None


async def enforce_platform_scope(request: Request, operator: AuthenticatedOperator) -> None:
    """Fail closed (HTTP 403) when caller lacks unscoped ``PLATFORM_ADMIN`` authority."""
    if operator.tenant_id is not None:
        raise_http_for_domain_error(
            AuthorizationError(
                code="PLATFORM_ADMIN_REQUIRED",
                message="Global platform administrator role is required for this endpoint.",
            )
        )
    if await is_platform_operator(request, operator):
        return
    raise_http_for_domain_error(
        AuthorizationError(
            code="PLATFORM_ADMIN_REQUIRED",
            message="Global platform administrator role is required for this endpoint.",
        )
    )


async def enforce_tenant_idor(
    request: Request, operator: AuthenticatedOperator, path_tenant_id: str
) -> None:
    """Fail closed (HTTP 403) unless caller matches ``path_tenant_id`` or holds ``PLATFORM_ADMIN``."""
    clean_path = path_tenant_id.strip()
    if operator.tenant_id is not None:
        if clean_path and operator.tenant_id.strip() == clean_path:
            return
        raise_http_for_domain_error(
            AuthorizationError(
                code="TENANT_IDOR_DENIED",
                message="Caller is not authorized to access another tenant's Control Plane resource.",
            )
        )
    if await is_platform_operator(request, operator):
        return
    raise_http_for_domain_error(
        AuthorizationError(
            code="TENANT_IDOR_DENIED",
            message="Caller is not authorized to access another tenant's Control Plane resource.",
        )
    )


__all__ = [
    "CONTROL_PLANE_CAPABILITY_DESCRIPTORS",
    "ControlPlaneRuntime",
    "build_control_plane_capability_catalog",
    "enforce_platform_scope",
    "enforce_tenant_idor",
    "is_platform_operator",
    "require_control_plane_runtime",
    "require_idempotency_key",
]
