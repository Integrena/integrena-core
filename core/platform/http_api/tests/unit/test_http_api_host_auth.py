"""Unit tests for ApiHostServices, RequireCapability, and require_plugin_state."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Annotated

import pytest
from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient

from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode, PlatformCapability
from http_api import (
    ApiHostServices,
    ApiPluginRuntimeExtensions,
    AuthenticatedOperator,
    PiiVisibilityMode,
    RequireCapability,
    extract_bearer_token,
    get_api_host,
    require_plugin_state,
    resolve_resource_pii_visibility_mode,
)
from seedwork import AuthorizationError, DomainError, InternalError, Result


@dataclass(frozen=True)
class _DemoPluginState:
    label: str


class _AllowingAuthzRuntime:
    def __init__(self) -> None:
        self.last_resource_id: str | None = None
        self.last_capability: str | None = None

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
    ) -> Result[AuthenticatedOperator, DomainError]:
        _ = (bearer_token, resource_type, client_ip, isolation_scope, required_root_org_unit_id)
        self.last_resource_id = resource_id
        self.last_capability = str(required_capability)
        return Result.ok(
            AuthenticatedOperator(
                subject="op-1",
                org_unit_id=org_unit_id or "opco_root",
                actor_type=ActorType.HUMAN,
                decision=AuthzDecision(
                    effect=AuthzEffect.ALLOW,
                    reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
                    effective_role_ids=("role_viewer",),
                ),
            )
        )


@pytest.mark.unit
def test_extract_bearer_token_parses_valid_header() -> None:
    assert extract_bearer_token("Bearer abc.def.ghi") == "abc.def.ghi"
    assert extract_bearer_token("bearer   tok123  ") == "tok123"
    assert extract_bearer_token("Basic dXNlcjpwYXNz") is None
    assert extract_bearer_token("Bearer   ") is None
    assert extract_bearer_token(None) is None


@pytest.mark.unit
def test_require_capability_rejects_wildcard_pattern() -> None:
    with pytest.raises(ValueError, match="wildcards"):
        RequireCapability("ops:*", resource_type="demo")


@pytest.mark.unit
def test_require_capability_rejects_blank_resource_type() -> None:
    with pytest.raises(ValueError, match="resource_type"):
        RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="   ")


@pytest.mark.unit
def test_require_capability_rejects_blank_resource_id_param() -> None:
    with pytest.raises(ValueError, match="resource_id_param"):
        RequireCapability(
            PlatformCapability.OPS_VIEWER,
            resource_type="demo",
            resource_id_param="  ",
        )


@pytest.mark.unit
def test_get_api_host_fails_closed_when_missing() -> None:
    app = FastAPI()

    @app.get("/probe")
    async def _probe(request: Request) -> dict[str, str]:
        _ = get_api_host(request)
        return {"ok": "yes"}

    client = TestClient(app)
    resp = client.get("/probe")
    assert resp.status_code == 503


@pytest.mark.unit
def test_require_plugin_state_resolves_typed_state() -> None:
    app = FastAPI()
    app.state.api_host = ApiHostServices(
        authz_runtime=None,
        plugin_extensions=ApiPluginRuntimeExtensions(
            plugin_state={"demo": _DemoPluginState(label="active")}
        ),
    )

    @app.get("/state")
    async def _state(request: Request) -> dict[str, str]:
        st = require_plugin_state(request, "demo", _DemoPluginState)
        return {"label": st.label}

    client = TestClient(app)
    resp = client.get("/state")
    assert resp.status_code == 200
    assert resp.json() == {"label": "active"}


@pytest.mark.unit
def test_require_plugin_state_fails_closed_when_plugin_missing() -> None:
    app = FastAPI()
    app.state.api_host = ApiHostServices(authz_runtime=None)

    @app.get("/state")
    async def _state(request: Request) -> dict[str, str]:
        st = require_plugin_state(request, "missing", _DemoPluginState)
        return {"label": st.label}

    client = TestClient(app)
    resp = client.get("/state")
    assert resp.status_code == 503


@pytest.mark.unit
def test_require_capability_reads_explicit_resource_id_param_only() -> None:
    authz = _AllowingAuthzRuntime()
    app = FastAPI()
    app.state.api_host = ApiHostServices(authz_runtime=authz)

    @app.get("/items/{item_id}")
    async def _explicit(
        item_id: str,
        operator: Annotated[
            AuthenticatedOperator,
            Depends(
                RequireCapability(
                    PlatformCapability.OPS_VIEWER,
                    resource_type="item",
                    resource_id_param="item_id",
                )
            ),
        ],
    ) -> dict[str, str]:
        return {"subject": operator.subject, "item_id": item_id}

    @app.get("/slices/{slice_id}")
    async def _no_fallback(
        slice_id: str,
        operator: Annotated[
            AuthenticatedOperator,
            Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="slice")),
        ],
    ) -> dict[str, str]:
        return {"subject": operator.subject, "slice_id": slice_id}

    client = TestClient(app)
    r1 = client.get("/items/item-42", headers={"Authorization": "Bearer tok"})
    assert r1.status_code == 200
    assert authz.last_resource_id == "item-42"

    r2 = client.get("/slices/slc-99", headers={"Authorization": "Bearer tok"})
    assert r2.status_code == 200
    assert authz.last_resource_id is None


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
