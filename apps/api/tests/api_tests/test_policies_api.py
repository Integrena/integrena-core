"""API tests for generic Policies router schema discovery, CRUD lifecycle, and error handling."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from audit import PlatformAuditAction
from energy_store import ENERGY_REMOTE_DISCONNECT_POLICY_TYPE

from ._disconnect_policy_fakes import build_disconnect_policy_client
from ._fakes import InMemoryOpsStore


@pytest.mark.unit
def test_policy_types_endpoint_lists_energy_remote_disconnect_schema() -> None:
    client, harness, _, _, _, _ = build_disconnect_policy_client()
    token = harness.mint_token("usr_viewer")
    resp = client.get(
        "/api/v1/policies/types",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    items = resp.json()["items"]
    assert len(items) == 1
    assert items[0]["policy_type"] == ENERGY_REMOTE_DISCONNECT_POLICY_TYPE
    assert items[0]["display_name"] == "Remote Disconnection Policy"
    assert any(f["key"] == "happy_hour_blackouts" for f in items[0]["fields"])


@pytest.mark.unit
def test_generic_policies_crud_lifecycle_supports_multiple_named_policies() -> None:
    client, harness, ops_store, _, _, _ = build_disconnect_policy_client()
    viewer_tok = harness.mint_token("usr_viewer")
    op_tok = harness.mint_token("usr_operator")

    create_payload = {
        "policy_key": "residential_credit_disconnect",
        "name": "Residential Credit Disconnect",
        "policy_type": ENERGY_REMOTE_DISCONNECT_POLICY_TYPE,
        "description": "Strict residential disconnect window with midday happy hour.",
        "scope_json": {"tariff_class": "RESIDENTIAL"},
        "config_json": {
            "iana_timezone": "America/Chicago",
            "allowed_weekdays": [0, 1, 2, 3, 4],
            "allowed_window_start_local": "08:30",
            "allowed_window_end_local": "15:30",
            "friday_cutoff_local": "12:00",
            "happy_hour_blackouts": [
                {"start_local": "12:00", "end_local": "13:00", "label": "Lunch Peak"}
            ],
            "default_command_ttl_minutes": 180,
            "max_commands_per_hes_per_min": 250,
        },
        "reason": "Initial residential policy setup",
    }
    forbidden = client.post(
        "/api/v1/policies",
        json=create_payload,
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert forbidden.status_code == 403

    created = client.post(
        "/api/v1/policies",
        json=create_payload,
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert created.status_code == 201
    body = created.json()
    policy_id = body["id"]
    assert body["name"] == "Residential Credit Disconnect"
    assert body["version"] == 1
    assert body["config_json"]["happy_hour_blackouts"][0]["label"] == "Lunch Peak"

    updated = client.put(
        f"/api/v1/policies/{policy_id}",
        json={
            "name": "Residential Credit Disconnect v2",
            "config_json": {
                **body["config_json"],
                "default_command_ttl_minutes": 360,
            },
            "reason": "Extended TTL window",
        },
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert updated.status_code == 200
    assert updated.json()["version"] == 2
    assert updated.json()["config_json"]["default_command_ttl_minutes"] == 360

    listed = client.get(
        "/api/v1/policies",
        params={"policy_type": ENERGY_REMOTE_DISCONNECT_POLICY_TYPE},
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert listed.status_code == 200
    assert len(listed.json()["items"]) == 1

    admin_tok = harness.mint_token("usr_replay_admin")
    forbidden_del = client.delete(
        f"/api/v1/policies/{policy_id}",
        params={"reason": "Retired policy"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert forbidden_del.status_code == 403

    noop_put = client.put(
        f"/api/v1/policies/{policy_id}",
        json={"name": updated.json()["name"], "reason": "No-op update check"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert noop_put.status_code == 200
    assert noop_put.json()["version"] == 2

    deleted = client.delete(
        f"/api/v1/policies/{policy_id}",
        params={"reason": "Retired policy"},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert deleted.status_code == 200
    assert deleted.json()["deleted"] is True

    actions = {e.action for e in ops_store.audit_entries}
    assert PlatformAuditAction.POLICY_CREATE.value in actions
    assert PlatformAuditAction.POLICY_UPDATE.value in actions
    assert PlatformAuditAction.POLICY_DELETE.value in actions


@pytest.mark.unit
def test_policies_router_resolves_by_id_or_key() -> None:
    client, harness, _, _, _, _ = build_disconnect_policy_client()
    viewer_tok = harness.mint_token("usr_viewer")
    op_tok = harness.mint_token("usr_operator")
    admin_tok = harness.mint_token("usr_replay_admin")

    created = client.post(
        "/api/v1/policies",
        json={
            "policy_key": "lookup_policy",
            "name": "Lookup Policy",
            "policy_type": ENERGY_REMOTE_DISCONNECT_POLICY_TYPE,
            "config_json": {"iana_timezone": "Asia/Kolkata"},
            "reason": "Seed lookup policy",
        },
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert created.status_code == 201
    policy_id = created.json()["id"]

    by_id = client.get(
        f"/api/v1/policies/{policy_id}",
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert by_id.status_code == 200
    assert by_id.json()["policy_key"] == "lookup_policy"

    by_key = client.get(
        "/api/v1/policies/lookup_policy",
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert by_key.status_code == 200
    assert by_key.json()["id"] == policy_id

    assert (
        client.get(
            "/api/v1/policies/pol_does_not_exist",
            headers={"Authorization": f"Bearer {viewer_tok}"},
        ).status_code
        == 404
    )
    assert (
        client.put(
            "/api/v1/policies/pol_does_not_exist",
            json={"name": "Nope", "reason": "Test missing policy"},
            headers={"Authorization": f"Bearer {op_tok}"},
        ).status_code
        == 404
    )
    assert (
        client.delete(
            "/api/v1/policies/pol_does_not_exist",
            params={"reason": "Test missing policy"},
            headers={"Authorization": f"Bearer {admin_tok}"},
        ).status_code
        == 404
    )


@pytest.mark.unit
def test_policies_router_rejects_invalid_config_or_missing_reason() -> None:
    client, harness, _, _, _, _ = build_disconnect_policy_client()
    op_tok = harness.mint_token("usr_operator")

    bad_cfg = client.post(
        "/api/v1/policies",
        json={
            "policy_key": "bad_policy",
            "name": "Bad Policy",
            "policy_type": ENERGY_REMOTE_DISCONNECT_POLICY_TYPE,
            "config_json": {"iana_timezone": "Invalid/Timezone"},
            "reason": "Invalid tz test",
        },
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert bad_cfg.status_code == 422

    missing_reason = client.post(
        "/api/v1/policies",
        json={
            "policy_key": "no_reason_policy",
            "name": "No Reason Policy",
            "policy_type": ENERGY_REMOTE_DISCONNECT_POLICY_TYPE,
            "config_json": {"iana_timezone": "UTC"},
        },
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert missing_reason.status_code == 422


@pytest.mark.unit
def test_policies_router_returns_503_when_unavailable() -> None:
    _, harness, _, _, _, _ = build_disconnect_policy_client()
    viewer_tok = harness.mint_token("usr_viewer")
    op_tok = harness.mint_token("usr_operator")
    admin_tok = harness.mint_token("usr_replay_admin")
    unavail_app = create_app(
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            ops_store=InMemoryOpsStore(),
            policy_repo=None,
            policy_registry=None,
        )
    )
    unavail_client = TestClient(unavail_app)
    assert (
        unavail_client.get(
            "/api/v1/policies/types",
            headers={"Authorization": f"Bearer {viewer_tok}"},
        ).status_code
        == 503
    )
    assert (
        unavail_client.get(
            "/api/v1/policies",
            headers={"Authorization": f"Bearer {viewer_tok}"},
        ).status_code
        == 503
    )
    assert (
        unavail_client.get(
            "/api/v1/policies/pol_1",
            headers={"Authorization": f"Bearer {viewer_tok}"},
        ).status_code
        == 503
    )
    assert (
        unavail_client.post(
            "/api/v1/policies",
            json={
                "policy_key": "x_pol",
                "name": "X",
                "policy_type": ENERGY_REMOTE_DISCONNECT_POLICY_TYPE,
                "config_json": {},
                "reason": "Unavailable test",
            },
            headers={"Authorization": f"Bearer {op_tok}"},
        ).status_code
        == 503
    )
    assert (
        unavail_client.put(
            "/api/v1/policies/pol_1",
            json={"name": "Y", "reason": "Unavailable test"},
            headers={"Authorization": f"Bearer {op_tok}"},
        ).status_code
        == 503
    )
    assert (
        unavail_client.delete(
            "/api/v1/policies/pol_1",
            params={"reason": "Unavailable test"},
            headers={"Authorization": f"Bearer {admin_tok}"},
        ).status_code
        == 503
    )
