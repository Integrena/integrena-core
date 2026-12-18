"""Layer-1 API tests for generic Policies router schema discovery, CRUD lifecycle, and error handling."""

from __future__ import annotations

from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from audit import PlatformAuditAction
from policies import (
    Policy,
    PolicyFieldSpec,
    PolicyFieldType,
    PolicyTypeDescriptor,
    PolicyTypeRegistry,
)
from seedwork import DomainError, JsonDict, Result, ValidationError

from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness

_SAMPLE_POLICY_TYPE = "platform.dispatch_window"


class _InMemoryPolicyRepo:
    def __init__(self) -> None:
        self.policies: dict[str, Policy] = {}

    async def get_by_id(self, policy_id: str) -> Policy | None:
        return self.policies.get(policy_id.strip())

    async def get_by_key(self, policy_key: str) -> Policy | None:
        clean = policy_key.strip().lower()
        return next((p for p in self.policies.values() if p.policy_key == clean), None)

    async def list_policies(
        self, *, policy_type: str | None = None, active_only: bool = False
    ) -> tuple[Policy, ...]:
        items = list(self.policies.values())
        if policy_type:
            clean = policy_type.strip().lower()
            items = [p for p in items if p.policy_type == clean]
        if active_only:
            items = [p for p in items if p.is_active]
        return tuple(sorted(items, key=lambda p: (p.policy_type, p.name)))

    async def save(self, policy: Policy) -> Result[Policy, DomainError]:
        self.policies[policy.id] = policy
        return Result.ok(policy)

    async def delete(self, policy_id: str) -> Result[bool, DomainError]:
        return Result.ok(self.policies.pop(policy_id.strip(), None) is not None)


def _validate_dispatch_window(raw: JsonDict) -> Result[JsonDict, DomainError]:
    tz_raw = raw.get("iana_timezone", "UTC")
    if not isinstance(tz_raw, str):
        return Result.fail(
            ValidationError(code="INVALID_POLICY_CONFIG", message="iana_timezone must be a string.")
        )
    try:
        ZoneInfo(tz_raw.strip())
    except ZoneInfoNotFoundError:
        return Result.fail(
            ValidationError(
                code="INVALID_POLICY_CONFIG",
                message=f"Unknown IANA timezone '{tz_raw}'.",
            )
        )
    return Result.ok(
        {
            "iana_timezone": tz_raw.strip(),
            "default_ttl_minutes": raw.get("default_ttl_minutes", 180),
            "blackout_windows": raw.get("blackout_windows", []),
        }
    )


def _build_policies_client() -> tuple[TestClient, OidcTestHarness, InMemoryPlatformOpsStore]:
    registry = PolicyTypeRegistry()
    registry.register(
        PolicyTypeDescriptor(
            policy_type=_SAMPLE_POLICY_TYPE,
            display_name="Dispatch Window Policy",
            description="Generic Layer-1 operational dispatch window policy.",
            category="operations",
            default_config={
                "iana_timezone": "UTC",
                "default_ttl_minutes": 180,
                "blackout_windows": [],
            },
            fields=(
                PolicyFieldSpec("iana_timezone", "IANA Timezone", PolicyFieldType.STRING),
                PolicyFieldSpec(
                    "blackout_windows",
                    "Blackout Windows",
                    PolicyFieldType.TIME_RANGES,
                    required=False,
                ),
                PolicyFieldSpec(
                    "default_ttl_minutes",
                    "Default TTL (Minutes)",
                    PolicyFieldType.INTEGER,
                    required=False,
                ),
            ),
            validator=_validate_dispatch_window,
        )
    )
    harness = OidcTestHarness()
    ops_store = InMemoryPlatformOpsStore()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            platform_ops_store=ops_store,
            policy_repo=_InMemoryPolicyRepo(),
            policy_registry=registry,
        ),
        manifests=(),
    )
    return TestClient(app), harness, ops_store


@pytest.mark.unit
def test_policy_types_endpoint_lists_registered_schema() -> None:
    client, harness, _ = _build_policies_client()
    token = harness.mint_token("usr_viewer")
    resp = client.get("/api/v1/policies/types", headers={"Authorization": f"Bearer {token}"})
    assert resp.status_code == 200
    items = resp.json()["items"]
    assert len(items) == 1
    assert items[0]["policy_type"] == _SAMPLE_POLICY_TYPE
    assert items[0]["display_name"] == "Dispatch Window Policy"
    assert any(f["key"] == "blackout_windows" for f in items[0]["fields"])


@pytest.mark.unit
def test_generic_policies_crud_lifecycle_supports_multiple_named_policies() -> None:
    client, harness, ops_store = _build_policies_client()
    viewer_h = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    op_h = {"Authorization": f"Bearer {harness.mint_token('usr_operator')}"}
    admin_h = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}

    create_payload = {
        "policy_key": "default_dispatch_window",
        "name": "Default Dispatch Window",
        "policy_type": _SAMPLE_POLICY_TYPE,
        "description": "Operational dispatch window with midday blackout.",
        "scope_json": {"tier": "STANDARD"},
        "config_json": {
            "iana_timezone": "America/Chicago",
            "blackout_windows": [{"start_local": "12:00", "end_local": "13:00", "label": "Peak"}],
            "default_ttl_minutes": 180,
        },
        "reason": "Initial policy setup",
    }
    assert client.post("/api/v1/policies", json=create_payload, headers=viewer_h).status_code == 403

    created = client.post("/api/v1/policies", json=create_payload, headers=op_h)
    assert created.status_code == 201
    body = created.json()
    policy_id = body["id"]
    assert body["name"] == "Default Dispatch Window"
    assert body["version"] == 1
    assert body["config_json"]["blackout_windows"][0]["label"] == "Peak"

    updated = client.put(
        f"/api/v1/policies/{policy_id}",
        json={
            "name": "Default Dispatch Window v2",
            "config_json": {**body["config_json"], "default_ttl_minutes": 360},
            "reason": "Extended TTL window",
        },
        headers=op_h,
    )
    assert updated.status_code == 200
    assert updated.json()["version"] == 2
    assert updated.json()["config_json"]["default_ttl_minutes"] == 360

    listed = client.get(
        "/api/v1/policies", params={"policy_type": _SAMPLE_POLICY_TYPE}, headers=viewer_h
    )
    assert listed.status_code == 200
    assert len(listed.json()["items"]) == 1

    assert (
        client.delete(
            f"/api/v1/policies/{policy_id}", params={"reason": "Retired"}, headers=op_h
        ).status_code
        == 403
    )

    noop_put = client.put(
        f"/api/v1/policies/{policy_id}",
        json={"name": updated.json()["name"], "reason": "No-op update check"},
        headers=op_h,
    )
    assert noop_put.status_code == 200
    assert noop_put.json()["version"] == 2

    deleted = client.delete(
        f"/api/v1/policies/{policy_id}", params={"reason": "Retired policy"}, headers=admin_h
    )
    assert deleted.status_code == 200
    assert deleted.json()["deleted"] is True

    actions = {e.action for e in ops_store.audit_entries}
    assert PlatformAuditAction.POLICY_CREATE.value in actions
    assert PlatformAuditAction.POLICY_UPDATE.value in actions
    assert PlatformAuditAction.POLICY_DELETE.value in actions


@pytest.mark.unit
def test_policies_router_resolves_by_id_or_key() -> None:
    client, harness, _ = _build_policies_client()
    viewer_h = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    op_h = {"Authorization": f"Bearer {harness.mint_token('usr_operator')}"}
    admin_h = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}

    created = client.post(
        "/api/v1/policies",
        json={
            "policy_key": "lookup_policy",
            "name": "Lookup Policy",
            "policy_type": _SAMPLE_POLICY_TYPE,
            "config_json": {"iana_timezone": "Asia/Kolkata"},
            "reason": "Seed lookup policy",
        },
        headers=op_h,
    )
    assert created.status_code == 201
    policy_id = created.json()["id"]

    assert client.get(f"/api/v1/policies/{policy_id}", headers=viewer_h).json()["policy_key"] == (
        "lookup_policy"
    )
    assert client.get("/api/v1/policies/lookup_policy", headers=viewer_h).json()["id"] == policy_id
    assert client.get("/api/v1/policies/pol_missing", headers=viewer_h).status_code == 404
    assert (
        client.put(
            "/api/v1/policies/pol_missing",
            json={"name": "Nope", "reason": "Missing"},
            headers=op_h,
        ).status_code
        == 404
    )
    assert (
        client.delete(
            "/api/v1/policies/pol_missing", params={"reason": "Missing"}, headers=admin_h
        ).status_code
        == 404
    )


@pytest.mark.unit
def test_policies_router_rejects_invalid_config_or_missing_reason() -> None:
    client, harness, _ = _build_policies_client()
    op_h = {"Authorization": f"Bearer {harness.mint_token('usr_operator')}"}

    bad_cfg = client.post(
        "/api/v1/policies",
        json={
            "policy_key": "bad_policy",
            "name": "Bad Policy",
            "policy_type": _SAMPLE_POLICY_TYPE,
            "config_json": {"iana_timezone": "Invalid/Timezone"},
            "reason": "Invalid tz test",
        },
        headers=op_h,
    )
    assert bad_cfg.status_code == 422

    missing_reason = client.post(
        "/api/v1/policies",
        json={
            "policy_key": "no_reason_policy",
            "name": "No Reason Policy",
            "policy_type": _SAMPLE_POLICY_TYPE,
            "config_json": {"iana_timezone": "UTC"},
        },
        headers=op_h,
    )
    assert missing_reason.status_code == 422


@pytest.mark.unit
def test_policies_router_returns_503_when_unavailable() -> None:
    harness = OidcTestHarness()
    viewer_h = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    op_h = {"Authorization": f"Bearer {harness.mint_token('usr_operator')}"}
    admin_h = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}
    unavail = TestClient(
        create_app(
            runtime=ApiRuntime(
                authz_runtime=harness.authz_runtime,
                platform_ops_store=InMemoryPlatformOpsStore(),
                policy_repo=None,
                policy_registry=None,
            ),
            manifests=(),
        )
    )
    assert unavail.get("/api/v1/policies/types", headers=viewer_h).status_code == 503
    assert unavail.get("/api/v1/policies", headers=viewer_h).status_code == 503
    assert unavail.get("/api/v1/policies/pol_1", headers=viewer_h).status_code == 503
    assert (
        unavail.post(
            "/api/v1/policies",
            json={
                "policy_key": "x_pol",
                "name": "X",
                "policy_type": _SAMPLE_POLICY_TYPE,
                "config_json": {},
                "reason": "Unavailable test",
            },
            headers=op_h,
        ).status_code
        == 503
    )
    assert (
        unavail.put(
            "/api/v1/policies/pol_1", json={"name": "Y", "reason": "Unavailable test"}, headers=op_h
        ).status_code
        == 503
    )
    assert (
        unavail.delete(
            "/api/v1/policies/pol_1", params={"reason": "Unavailable test"}, headers=admin_h
        ).status_code
        == 503
    )
