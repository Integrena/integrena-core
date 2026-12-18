"""Unit tests for AuthzTenantScopeResolver, TenantRootAuthzDirectoryAdapter, and RequireCapability."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Annotated

import pytest
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from authz import (
    ActorType,
    AuthzReasonCode,
    HybridLocalAuthorizationEngine,
    InMemoryAuthzDirectory,
    InMemoryGlobalAuthzCatalog,
    L1LruPrincipalCache,
    MembershipDTO,
    MembershipScope,
    OrgUnitLevel,
    OrgUnitNodeDTO,
    PlatformCapability,
    PrincipalSnapshotDTO,
    RoleAssignmentDTO,
    RoleDefinitionDTO,
    TokenClaims,
    TokenVerifierPort,
    TrustedIssuerDTO,
    UserStatus,
)
from http_api import (
    ApiHostServices,
    AuthenticatedOperator,
    LocalPdpAuthzRuntime,
    RequireCapability,
)
from seedwork import DomainError, Result
from sharding.application.request_scope import (
    AuthzTenantScopeResolver,
    TenantRootAuthzDirectoryAdapter,
    default_tenant_root_org_unit_id,
)
from sharding.domain.context import TenantContext, bound_tenant_context, current_tenant_context


class _StaticTokenVerifier(TokenVerifierPort):
    def __init__(self, claims_by_token: dict[str, TokenClaims]) -> None:
        self._claims = claims_by_token

    async def verify(self, token: str) -> Result[TokenClaims, DomainError]:
        return Result.ok(self._claims[token])


def _claims_for(tenant_id: str | None, *, sub: str = "user-1") -> TokenClaims:
    now = datetime.now(UTC)
    return TokenClaims(
        subject=sub,
        issuer="https://idp.example.test",
        audiences=("integrena-api",),
        expires_at=now + timedelta(minutes=15),
        issued_at=now,
        actor_type=ActorType.HUMAN,
        tenant_id=tenant_id,
    )


def _build_mt_authz_runtime(*, tenant_id: str, sub: str = "user-1") -> LocalPdpAuthzRuntime:
    root_org = default_tenant_root_org_unit_id(tenant_id)
    base_dir = InMemoryAuthzDirectory(
        principals=(
            PrincipalSnapshotDTO(
                user_id=sub,
                email=f"{sub}@acme.test",
                status=UserStatus.ACTIVE,
                memberships=(
                    MembershipDTO(
                        org_unit_id=root_org,
                        scope=MembershipScope.SUBTREE,
                    ),
                ),
                role_assignments=(
                    RoleAssignmentDTO(
                        role_id="role_ops",
                        org_unit_id=root_org,
                    ),
                ),
            ),
        ),
        org_units=(
            OrgUnitNodeDTO(
                org_unit_id=root_org,
                name=root_org,
                level=OrgUnitLevel.OPERATING_COMPANY,
                hierarchy_path=root_org,
            ),
        ),
        roles=(
            RoleDefinitionDTO(
                role_id="role_ops",
                name="Ops",
                capabilities=frozenset({PlatformCapability.OPS_VIEWER.value}),
                is_system=True,
            ),
        ),
    )
    catalog = InMemoryGlobalAuthzCatalog(
        trusted_issuers=(
            TrustedIssuerDTO(
                issuer_url="https://idp.example.test",
                allowed_audiences=("integrena-api",),
            ),
        ),
        capabilities={},
        system_roles={},
        policy_rules=(),
    )
    pdp = HybridLocalAuthorizationEngine(
        catalog=catalog,
        cache=L1LruPrincipalCache(),
        directory=TenantRootAuthzDirectoryAdapter(base_directory=base_dir),
        required_root_org_unit_id=None,
    )
    return LocalPdpAuthzRuntime(
        token_verifier=_StaticTokenVerifier({"tok": _claims_for(tenant_id, sub=sub)}),
        pdp_engine=pdp,
        default_org_unit_id=None,
        tenant_scope_resolver=AuthzTenantScopeResolver(app_slug="platform"),
    )


@pytest.mark.unit
def test_authz_tenant_scope_resolver_rejects_missing_or_mismatched_claims() -> None:
    resolver = AuthzTenantScopeResolver(app_slug="platform")
    missing = resolver.resolve_from_claims(
        claims=_claims_for(None),
        requested_org_unit_id=None,
        requested_tenant_id=None,
    )
    assert missing.is_err
    assert missing.unwrap_err().code == AuthzReasonCode.DENIED_NOT_ORG_UNIT_MEMBER.value

    mismatch = resolver.resolve_from_claims(
        claims=_claims_for("tenant-a"),
        requested_org_unit_id=None,
        requested_tenant_id="tenant-b",
    )
    assert mismatch.is_err
    assert mismatch.unwrap_err().code == "TENANT_CLAIM_MISMATCH"

    ok = resolver.resolve_from_claims(
        claims=_claims_for("tenant-a"),
        requested_org_unit_id=None,
        requested_tenant_id="tenant-a",
    )
    assert ok.is_ok
    scope = ok.unwrap()
    assert scope.tenant_id == "tenant-a"
    assert scope.isolation_scope == "tenant:tenant-a"
    assert scope.required_root_org_unit_id == "org_tenant_a"


@pytest.mark.unit
def test_require_capability_binds_tenant_context_on_mt_route() -> None:
    runtime = _build_mt_authz_runtime(tenant_id="tenant-alpha")

    @contextlib.contextmanager
    def _binder(operator: AuthenticatedOperator) -> Iterator[None]:
        assert operator.tenant_id is not None
        with bound_tenant_context(
            TenantContext(
                tenant_id=operator.tenant_id,
                app_slug=operator.app_slug or "platform",
                org_unit_id=operator.org_unit_id,
            )
        ):
            yield

    app = FastAPI()
    app.state.api_host = ApiHostServices(
        authz_runtime=runtime,
        tenant_context_binder=_binder,
    )

    @app.get("/mt-check")
    def _mt_route(
        operator: Annotated[
            AuthenticatedOperator,
            Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="connection")),
        ],
    ) -> dict[str, str | None]:
        active = current_tenant_context()
        return {
            "operator_tenant": operator.tenant_id,
            "context_tenant": active.tenant_id if active is not None else None,
        }

    with TestClient(app) as client:
        ok_resp = client.get("/mt-check", headers={"Authorization": "Bearer tok"})
        assert ok_resp.status_code == 200
        assert ok_resp.json() == {
            "operator_tenant": "tenant-alpha",
            "context_tenant": "tenant-alpha",
        }
        assert current_tenant_context() is None

        spoof_resp = client.get(
            "/mt-check",
            headers={"Authorization": "Bearer tok", "x-integrena-tenant-id": "tenant-evil"},
        )
        assert spoof_resp.status_code == 403
        assert spoof_resp.json()["detail"]["code"] == "TENANT_CLAIM_MISMATCH"
