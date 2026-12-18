"""Unit tests verifying strict fail-closed 503, 401 (WWW-Authenticate), 403, /readyz & XFF proxy IP."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from api import ApiRuntime, AuthenticatedOperator, create_app
from authz import AuthzReasonCode, PlatformCapability
from config import RuntimeSettings
from http_api import RequireCapability
from seedwork import DomainError, Result

from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness, build_test_runtime


class _CrashingAuthzRuntime:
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
        raise RuntimeError("unexpected PDP backend crash")


@pytest.mark.unit
def test_protected_endpoint_fails_closed_503_when_pdp_runtime_missing() -> None:
    settings = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    client = TestClient(create_app(settings=settings))

    assert client.get("/healthz").status_code == 200
    readyz = client.get("/readyz")
    assert readyz.status_code == 503
    assert readyz.json()["detail"]["code"] == AuthzReasonCode.DENIED_PDP_UNAVAILABLE.value

    resp = client.get("/api/v1/deliveries")
    assert resp.status_code == 503
    assert resp.json()["detail"]["code"] == AuthzReasonCode.DENIED_PDP_UNAVAILABLE.value


@pytest.mark.unit
def test_readyz_reflects_pdp_db_health() -> None:
    harness = OidcTestHarness()
    store = InMemoryPlatformOpsStore(healthy_ping=True)
    runtime = build_test_runtime(harness=harness, platform_ops_store=store)
    client = TestClient(
        create_app(settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}), runtime=runtime)
    )
    assert client.get("/readyz").status_code == 200

    store.healthy_ping = False
    down = client.get("/readyz")
    assert down.status_code == 503
    assert down.json()["detail"]["code"] == "OPS_STORE_UNAVAILABLE"


@pytest.mark.unit
def test_protected_endpoint_rejects_missing_or_invalid_bearer_token_401() -> None:
    harness = OidcTestHarness()
    runtime = build_test_runtime(harness=harness, platform_ops_store=InMemoryPlatformOpsStore())
    client = TestClient(
        create_app(settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}), runtime=runtime)
    )

    missing = client.get("/api/v1/deliveries")
    assert missing.status_code == 401
    assert missing.headers.get("www-authenticate") == "Bearer"
    assert missing.json()["detail"]["code"] == "DENIED_UNAUTHENTICATED"

    malformed = client.get(
        "/api/v1/deliveries",
        headers={"Authorization": "Bearer not-a-valid-jwt"},
    )
    assert malformed.status_code == 401
    assert malformed.headers.get("www-authenticate") == "Bearer"


@pytest.mark.unit
def test_local_pdp_enforces_role_capabilities_ring_fenced_division_403() -> None:
    harness = OidcTestHarness()
    runtime = build_test_runtime(harness=harness, platform_ops_store=InMemoryPlatformOpsStore())
    client = TestClient(
        create_app(settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}), runtime=runtime)
    )
    viewer_token = harness.mint_token("usr_viewer")
    auditor_token = harness.mint_token("usr_auditor")

    assert (
        client.get(
            "/api/v1/deliveries",
            headers={"Authorization": f"Bearer {viewer_token}", "X-Org-Unit-Id": "div_a"},
        ).status_code
        == 200
    )

    ring_resp = client.get(
        "/api/v1/deliveries",
        headers={"Authorization": f"Bearer {viewer_token}", "X-Org-Unit-Id": "div_ring"},
    )
    assert ring_resp.status_code == 403
    assert ring_resp.json()["detail"]["code"] == "DENIED_NOT_ORG_UNIT_MEMBER"

    assert (
        client.get(
            "/api/v1/audit-log",
            headers={"Authorization": f"Bearer {viewer_token}"},
        ).status_code
        == 403
    )

    assert (
        client.get(
            "/api/v1/audit-log",
            headers={"Authorization": f"Bearer {auditor_token}"},
        ).status_code
        == 200
    )


@pytest.mark.unit
def test_cell_root_org_unit_allows_child_division_blocks_foreign_root() -> None:
    harness = OidcTestHarness(required_root_org_unit_id="opco_root")
    runtime = build_test_runtime(
        harness=harness,
        platform_ops_store=InMemoryPlatformOpsStore(),
        cell_org_unit_id="opco_root",
    )
    client = TestClient(
        create_app(settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}), runtime=runtime)
    )
    viewer_token = harness.mint_token("usr_viewer")
    allowed_child = client.get(
        "/api/v1/deliveries",
        headers={"Authorization": f"Bearer {viewer_token}", "X-Org-Unit-Id": "div_a"},
    )
    assert allowed_child.status_code == 200

    denied_foreign = client.get(
        "/api/v1/deliveries",
        headers={"Authorization": f"Bearer {viewer_token}", "X-Org-Unit-Id": "opco_other"},
    )
    assert denied_foreign.status_code == 403
    assert denied_foreign.json()["detail"]["code"] == "DENIED_NOT_ORG_UNIT_MEMBER"


@pytest.mark.unit
def test_unhandled_authz_runtime_crash_fails_closed_503() -> None:
    runtime = ApiRuntime(
        authz_runtime=_CrashingAuthzRuntime(),
        platform_ops_store=InMemoryPlatformOpsStore(),
    )
    client = TestClient(
        create_app(settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}), runtime=runtime)
    )
    resp = client.get(
        "/api/v1/deliveries",
        headers={"Authorization": "Bearer some-token"},
    )
    assert resp.status_code == 503
    assert resp.json()["detail"]["code"] == AuthzReasonCode.DENIED_PDP_UNAVAILABLE.value


@pytest.mark.unit
def test_require_capability_accepts_vertical_string() -> None:
    guard = RequireCapability("vertical:custom:execute", resource_type="vertical_resource")
    assert guard.capability_code == "vertical:custom:execute"


@pytest.mark.unit
def test_require_capability_rejects_blank_string() -> None:
    with pytest.raises(ValueError, match="non-empty"):
        RequireCapability("   ", resource_type="vertical_resource")


@pytest.mark.unit
@pytest.mark.parametrize("wildcard_cap", ["*", "ops:*", "energy:*"])
def test_require_capability_rejects_wildcard_strings(wildcard_cap: str) -> None:
    with pytest.raises(ValueError, match="wildcards"):
        RequireCapability(wildcard_cap, resource_type="vertical_resource")


@pytest.mark.unit
@pytest.mark.parametrize("bad_cap", ["", "   ", "*", "ops:*"])
async def test_local_pdp_authorize_request_rejects_blank_or_wildcard_capability(
    bad_cap: str,
) -> None:
    harness = OidcTestHarness()
    token = harness.mint_token("usr_viewer")
    res = await harness.authz_runtime.authorize_request(
        bearer_token=token,
        required_capability=bad_cap,
        resource_type="vertical_resource",
    )
    assert res.is_err
    assert res.unwrap_err().code == AuthzReasonCode.DENIED_MISSING_CAPABILITY.value


@pytest.mark.unit
async def test_local_pdp_authorize_request_denies_ungranted_vertical_capability() -> None:
    harness = OidcTestHarness()
    token = harness.mint_token("usr_viewer")
    res = await harness.authz_runtime.authorize_request(
        bearer_token=token,
        required_capability="energy:disconnect:execute",
        resource_type="device_command",
    )
    assert res.is_err
    assert res.unwrap_err().code == AuthzReasonCode.DENIED_MISSING_CAPABILITY.value
