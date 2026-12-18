"""Unit tests for Control Plane FastAPI routes (fail-closed authz, IDOR, idempotency, happy flow)."""

from __future__ import annotations

from datetime import UTC, datetime

import httpx
import pytest

from authz import (
    ActorType,
    AuthzDecision,
    AuthzEffect,
    AuthzReasonCode,
    PlatformCapability,
)
from control_plane.adapters import to_authz_trusted_issuer
from control_plane.api import (
    ControlPlaneRuntime,
    build_control_plane_capability_catalog,
    create_control_plane_app,
)
from control_plane.domain import ControlPlaneCapability, PlanTier, SaasAppSpec
from control_plane.testing import (
    InMemoryAppCatalogRepository,
    InMemoryAppSubscriptionRepository,
    InMemoryCellPromotionRepository,
    InMemoryControlPlaneUnitOfWork,
    InMemoryIdempotencyRepository,
    InMemoryMembershipRepository,
    InMemorySaaSTenantRepository,
    InMemoryShardPlacementAdapter,
)
from database import DatabaseError
from http_api import AuthenticatedOperator, AuthzRuntimePort
from identity.application import GlobalHomeRealmResolver, ResolveHomeRealmUseCase
from identity.domain import TrustedIssuerConfig
from identity.testing import (
    FakeIdentityProviderAdmin,
    InMemoryExternalIdentityRepository,
    InMemoryUserDirectoryRepository,
)
from seedwork import AuthorizationError, DomainError, Result

_NOW = datetime(2026, 12, 18, 16, 0, tzinfo=UTC)


class _StubAuthzRuntime(AuthzRuntimePort):
    """Typed in-memory AuthzRuntimePort returning token-selected operator identities."""

    async def authorize_request(
        self,
        *,
        bearer_token: str | None,
        required_capability: PlatformCapability | str,
        resource_type: str,
        resource_id: str | None = None,
        org_unit_id: str | None = None,
        client_ip: str | None = None,
        isolation_scope: str = "default",
        required_root_org_unit_id: str | None = None,
        requested_tenant_id: str | None = None,
    ) -> Result[AuthenticatedOperator, DomainError]:
        del (
            resource_type,
            resource_id,
            org_unit_id,
            client_ip,
            isolation_scope,
            required_root_org_unit_id,
            requested_tenant_id,
        )
        cap_val = (
            required_capability.value
            if isinstance(required_capability, PlatformCapability)
            else str(required_capability)
        )
        if bearer_token == "platform-admin":
            return Result.ok(
                AuthenticatedOperator(
                    subject="op_root",
                    org_unit_id="org_root",
                    actor_type=ActorType.HUMAN,
                    roles=("role_platform_admin",),
                    decision=AuthzDecision(
                        effect=AuthzEffect.ALLOW,
                        reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
                        effective_role_ids=("role_platform_admin",),
                    ),
                )
            )
        if bearer_token == "unscoped-no-admin":
            if cap_val == ControlPlaneCapability.PLATFORM_ADMIN.value:
                return Result.fail(
                    AuthorizationError(code="CAPABILITY_DENIED", message="Missing platform admin.")
                )
            return Result.ok(
                AuthenticatedOperator(
                    subject="op_reader",
                    org_unit_id="org_root",
                    actor_type=ActorType.HUMAN,
                    roles=("role_reader",),
                    decision=AuthzDecision(
                        effect=AuthzEffect.ALLOW,
                        reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
                        effective_role_ids=("role_reader",),
                    ),
                )
            )
        if bearer_token == "tenant-other":
            return Result.ok(
                AuthenticatedOperator(
                    subject="op_other",
                    org_unit_id="org_other",
                    actor_type=ActorType.HUMAN,
                    tenant_id="tnt_someone_else",
                    roles=("role_platform_admin",),
                    decision=AuthzDecision(
                        effect=AuthzEffect.ALLOW,
                        reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
                        effective_role_ids=("role_platform_admin",),
                    ),
                )
            )
        return Result.fail(AuthorizationError(code="INVALID_TOKEN", message="Unauthorized."))


def _build_runtime(
    *, apps: InMemoryAppCatalogRepository | None = None
) -> tuple[ControlPlaneRuntime, list[str]]:
    invalidated: list[str] = []
    app_repo = apps or InMemoryAppCatalogRepository()
    app_repo.apps["sample_saas"] = SaasAppSpec(app_slug="sample_saas", display_name="Sample SaaS")
    tenants = InMemorySaaSTenantRepository()
    subs = InMemoryAppSubscriptionRepository()
    members = InMemoryMembershipRepository()
    idem = InMemoryIdempotencyRepository()
    promotions = InMemoryCellPromotionRepository()
    users = InMemoryUserDirectoryRepository()
    ext = InMemoryExternalIdentityRepository()
    uow = InMemoryControlPlaneUnitOfWork(
        tenants=tenants,
        subscriptions=subs,
        memberships=members,
        idempotency=idem,
        promotions=promotions,
        users=users,
        external_identities=ext,
    )
    rt = ControlPlaneRuntime(
        apps=app_repo,
        tenants=tenants,
        subscriptions=subs,
        memberships=members,
        idempotency=idem,
        promotions=promotions,
        uow=uow,
        shard_placement=InMemoryShardPlacementAdapter(),
        users=users,
        external_identities=ext,
        idp_admin=FakeIdentityProviderAdmin(),
        hrd_use_case=ResolveHomeRealmUseCase(
            resolvers=(),
            fallback=GlobalHomeRealmResolver(
                issuer="https://auth.integrena.test", client_id="cli_global"
            ),
        ),
        cache_invalidator=invalidated.append,
        clock=lambda: _NOW,
    )
    return rt, invalidated


@pytest.mark.unit
def test_control_plane_capability_catalog_merges_cleanly() -> None:
    catalog = build_control_plane_capability_catalog()
    assert ControlPlaneCapability.TENANTS_WRITE.value in catalog
    assert PlatformCapability.OPS_VIEWER.value in catalog


@pytest.mark.unit
async def test_control_plane_api_fail_closed_unwired_pdp() -> None:
    rt, _ = _build_runtime()
    app = create_control_plane_app(runtime=rt, authz_runtime=None)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://control.test"
    ) as client:
        denied = await client.get("/api/v1/control/shards")
        assert denied.status_code == 503

        hrd = await client.post("/api/v1/identity/home-realm", json={"email": "user@acme.com"})
        assert hrd.status_code == 200
        assert hrd.json()["realm"] == "integrena-global"


@pytest.mark.unit
async def test_control_plane_api_lifecycle_idor_enforced() -> None:
    rt, invalidated = _build_runtime()
    app = create_control_plane_app(runtime=rt, authz_runtime=_StubAuthzRuntime())
    admin_hdr = {"Authorization": "Bearer platform-admin"}
    other_hdr = {"Authorization": "Bearer tenant-other"}

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://control.test"
    ) as client:
        shard_res = await client.post(
            "/api/v1/control/shards",
            headers=admin_hdr,
            json={
                "shard_id": "shard-1",
                "shard_name": "Primary",
                "writer_dsn": "postgresql+asyncpg://u:p@h/d1",
                "reader_dsn": "postgresql+asyncpg://u:p@h/d1",
            },
        )
        assert shard_res.status_code == 201

        no_key = await client.post(
            "/api/v1/control/tenants",
            headers=admin_hdr,
            json={"name": "Acme", "plan_tier": PlanTier.FREE.value},
        )
        assert no_key.status_code == 422

        t_res = await client.post(
            "/api/v1/control/tenants",
            headers={**admin_hdr, "X-Idempotency-Key": "t-1"},
            json={"name": "Acme", "plan_tier": PlanTier.STANDARD.value},
        )
        assert t_res.status_code == 201
        tenant_id = t_res.json()["tenant_id"]

        # IDOR: tenant-other cannot call tenant-scoped endpoints on tenant_id
        idor = await client.get(
            f"/api/v1/control/tenants/{tenant_id}/entitlements",
            headers=other_hdr,
        )
        assert idor.status_code == 403
        # Platform scope blocked for tenant-other AND unscoped-no-admin
        plat_blocked = await client.get("/api/v1/control/shards", headers=other_hdr)
        assert plat_blocked.status_code == 403
        unscoped_blocked = await client.get(
            "/api/v1/control/shards", headers={"Authorization": "Bearer unscoped-no-admin"}
        )
        assert unscoped_blocked.status_code == 403
        ent_blocked = await client.post(
            "/api/v1/control/tenants/tnt_someone_else/subscriptions",
            headers=other_hdr,
            json={
                "app_slug": "sample_saas",
                "plan_tier": PlanTier.ENTERPRISE.value,
                "dedicated_shard_id": "shard-1",
            },
        )
        assert ent_blocked.status_code == 403

        sub = await client.post(
            f"/api/v1/control/tenants/{tenant_id}/subscriptions",
            headers=admin_hdr,
            json={"app_slug": "sample_saas", "plan_tier": PlanTier.STANDARD.value},
        )
        assert sub.status_code == 200
        assert sub.json()["shard_id"] == "shard-1"

        inv = await client.post(
            f"/api/v1/control/tenants/{tenant_id}/users",
            headers={**admin_hdr, "X-Idempotency-Key": "u-1"},
            json={"email": "ops@acme.io", "display_name": "Ops", "role_code": "ops_operator"},
        )
        assert inv.status_code == 201

        promo = await client.post(
            f"/api/v1/control/tenants/{tenant_id}/cell-promotion",
            headers=admin_hdr,
            json={"target_cell_name": "cell-acme", "resolver_ttl_seconds": 0},
        )
        assert promo.status_code == 200
        assert invalidated == [tenant_id]

        fin = await client.post(
            f"/api/v1/control/tenants/{tenant_id}/cell-promotion/finalize",
            headers=admin_hdr,
        )
        assert fin.status_code == 200
        assert fin.json()["state"] == "completed"


@pytest.mark.unit
async def test_control_plane_api_handles_database_unavailable_503() -> None:
    class _FailingAppsRepo(InMemoryAppCatalogRepository):
        async def get_by_slug(self, app_slug: str) -> SaasAppSpec | None:
            del app_slug
            raise DatabaseError("connection refused")

    rt, _ = _build_runtime(apps=_FailingAppsRepo())
    rt_admin = _StubAuthzRuntime()
    app = create_control_plane_app(runtime=rt, authz_runtime=rt_admin)
    admin_hdr = {"Authorization": "Bearer platform-admin"}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://control.test"
    ) as client:
        t_res = await client.post(
            "/api/v1/control/tenants",
            headers={**admin_hdr, "X-Idempotency-Key": "t-db-err"},
            json={"name": "Acme Err", "plan_tier": PlanTier.FREE.value},
        )
        tid = t_res.json()["tenant_id"]
        err_res = await client.post(
            f"/api/v1/control/tenants/{tid}/subscriptions",
            headers=admin_hdr,
            json={"app_slug": "sample_saas", "plan_tier": PlanTier.FREE.value},
        )
        assert err_res.status_code == 503
        assert err_res.json()["detail"]["code"] == "DATABASE_UNAVAILABLE"


@pytest.mark.unit
def test_to_authz_trusted_issuer_projection() -> None:
    cfg = TrustedIssuerConfig.create(
        issuer_url="https://auth.integrena.test",
        allowed_audiences=("integrena-api",),
        allowed_azp=("web-app",),
        host_header_override="casdoor.internal",
        now_utc=_NOW,
    ).unwrap()
    dto = to_authz_trusted_issuer(cfg)
    assert dto.issuer_url == "https://auth.integrena.test"
    assert dto.allowed_audiences == ("integrena-api",)
    assert dto.host_header_override == "casdoor.internal"
