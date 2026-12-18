"""Unit tests for fail-closed PII visibility resolution in http_api."""

from __future__ import annotations

import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient

from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode, PlatformCapability
from http_api import (
    ApiHostServices,
    AuthenticatedOperator,
    PiiVisibilityMode,
    resolve_resource_pii_visibility_mode,
)
from seedwork import AuthorizationError, DomainError, InternalError, Result


@pytest.mark.unit
def test_resolve_pii_visibility_fails_closed_on_runtime_crash() -> None:
    class _CrashingPiiAuthz:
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
            _ = (
                bearer_token,
                required_capability,
                resource_type,
                resource_id,
                org_unit_id,
                client_ip,
                isolation_scope,
                required_root_org_unit_id,
                requested_tenant_id,
            )
            raise RuntimeError("pdp boom")

    app = FastAPI()
    app.state.api_host = ApiHostServices(authz_runtime=_CrashingPiiAuthz())
    op = AuthenticatedOperator(
        subject="op-1",
        org_unit_id="opco_root",
        actor_type=ActorType.HUMAN,
        decision=AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
            effective_role_ids=("role_viewer",),
        ),
    )

    @app.get("/pii")
    async def _pii(request: Request) -> dict[str, str]:
        mode = await resolve_resource_pii_visibility_mode(
            request, operator=op, resource_type="consumer"
        )
        return {"mode": mode.value}

    resp = TestClient(app).get("/pii", headers={"Authorization": "Bearer tok"})
    assert resp.status_code == 503


@pytest.mark.unit
def test_resolve_pii_visibility_returns_masked_on_authorization_denial() -> None:
    class _DenyingPiiAuthz:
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
            _ = (
                bearer_token,
                required_capability,
                resource_type,
                resource_id,
                org_unit_id,
                client_ip,
                isolation_scope,
                required_root_org_unit_id,
                requested_tenant_id,
            )
            return Result.fail(AuthorizationError(code="DENIED", message="no pii viewer"))

    app = FastAPI()
    app.state.api_host = ApiHostServices(authz_runtime=_DenyingPiiAuthz())
    op = AuthenticatedOperator(
        subject="op-1",
        org_unit_id="opco_root",
        actor_type=ActorType.HUMAN,
        decision=AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
            effective_role_ids=("role_viewer",),
        ),
    )

    @app.get("/pii")
    async def _pii(request: Request) -> dict[str, str]:
        mode = await resolve_resource_pii_visibility_mode(
            request, operator=op, resource_type="consumer"
        )
        return {"mode": mode.value}

    resp = TestClient(app).get("/pii", headers={"Authorization": "Bearer tok"})
    assert resp.status_code == 200
    assert resp.json() == {"mode": PiiVisibilityMode.MASKED.value}


@pytest.mark.unit
def test_resolve_pii_visibility_maps_internal_error_to_503() -> None:
    class _InternalErrPiiAuthz:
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
            _ = (
                bearer_token,
                required_capability,
                resource_type,
                resource_id,
                org_unit_id,
                client_ip,
                isolation_scope,
                required_root_org_unit_id,
                requested_tenant_id,
            )
            return Result.fail(InternalError(code="INTERNAL", message="pdp internal failure"))

    app = FastAPI()
    app.state.api_host = ApiHostServices(authz_runtime=_InternalErrPiiAuthz())
    op = AuthenticatedOperator(
        subject="op-1",
        org_unit_id="opco_root",
        actor_type=ActorType.HUMAN,
        decision=AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
            effective_role_ids=("role_viewer",),
        ),
    )

    @app.get("/pii")
    async def _pii(request: Request) -> dict[str, str]:
        mode = await resolve_resource_pii_visibility_mode(
            request, operator=op, resource_type="consumer"
        )
        return {"mode": mode.value}

    resp = TestClient(app).get("/pii", headers={"Authorization": "Bearer tok"})
    assert resp.status_code == 503
