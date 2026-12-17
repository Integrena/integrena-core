"""SRP API tests for /api/v1/notifications audience isolation, preferences, routes, and deliveries."""

from __future__ import annotations

from typing import cast

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime, OpsStorePort
from audit import PlatformAuditAction
from authz import PlatformCapability
from config import CellSettings

from ._notification_test_fakes import StubAdminPort, StubInboxPort, StubPrefsPort
from ._workflow_test_fakes import StubAuthzRuntime, StubOpsStore


@pytest.mark.unit
def test_notifications_mark_read_enforces_audience_isolation() -> None:
    inbox = StubInboxPort()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime(
                {PlatformCapability.OPS_VIEWER}, roles=("role_ops_viewer",)
            ),
            notification_inbox=inbox,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/notifications/ntf_other_user/read",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 404
    assert "role_ops_viewer" in inbox.last_audiences


@pytest.mark.unit
def test_notifications_preference_enforces_non_suppressible_lock() -> None:
    ops_store = StubOpsStore()
    prefs = StubPrefsPort()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            ops_store=cast("OpsStorePort", ops_store),
            notification_prefs=prefs,
        ),
    )
    client = TestClient(app)
    locked = client.put(
        "/api/v1/notifications/preferences",
        json={"event_type": "energy.outage.escalated", "channel": "IN_APP", "enabled": False},
        headers={"Authorization": "Bearer tok"},
    )
    assert locked.status_code == 409
    assert ops_store.audits == []
    assert prefs.updated == []


@pytest.mark.unit
def test_notifications_preference_audits_before_mutating_within_128_chars() -> None:
    ops_store = StubOpsStore()
    prefs = StubPrefsPort()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            ops_store=cast("OpsStorePort", ops_store),
            notification_prefs=prefs,
        ),
    )
    client = TestClient(app)
    long_event = "e" * 128
    resp = client.put(
        "/api/v1/notifications/preferences",
        json={"event_type": long_event, "channel": "LOCAL_SINK", "enabled": False},
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 200
    assert len(ops_store.audits) == 1
    assert ops_store.audits[0].resource_id == long_event
    assert len(ops_store.audits[0].resource_id) <= 128
    assert ops_store.audits[0].metadata["channel"] == "LOCAL_SINK"


@pytest.mark.unit
def test_notification_route_create_fails_closed_when_audit_fails() -> None:
    ops_store = StubOpsStore(fail_audit=True)
    admin = StubAdminPort()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_REPLAY_ADMIN}),
            ops_store=cast("OpsStorePort", ops_store),
            notification_admin=admin,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/notifications/routes",
        json={
            "name": "Ops Alerts",
            "event_type": "energy.sync.failed",
            "channel": "IN_APP",
            "min_severity": "WARNING",
        },
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 503
    assert admin.created == []


@pytest.mark.unit
def test_notification_route_delete_returns_404_without_audit_when_missing() -> None:
    ops_store = StubOpsStore()
    admin = StubAdminPort()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_REPLAY_ADMIN}),
            ops_store=cast("OpsStorePort", ops_store),
            notification_admin=admin,
        ),
    )
    client = TestClient(app)
    resp = client.delete(
        "/api/v1/notifications/routes/nrt_missing",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 404
    assert ops_store.audits == []


@pytest.mark.unit
def test_notifications_update_unknown_route_returns_404() -> None:
    ops_store = StubOpsStore()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_REPLAY_ADMIN}),
            ops_store=cast("OpsStorePort", ops_store),
            notification_admin=StubAdminPort(),
        ),
    )
    client = TestClient(app)
    resp = client.put(
        "/api/v1/notifications/routes/nrt_unknown",
        json={
            "name": "Missing",
            "event_type": "energy.sync.failed",
            "channel": "IN_APP",
            "min_severity": "WARNING",
        },
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 404
    assert ops_store.audits == []


@pytest.mark.unit
def test_notification_delivery_retry_returns_202_with_audit() -> None:
    ops_store = StubOpsStore()
    admin = StubAdminPort()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_OPERATOR}),
            ops_store=cast("OpsStorePort", ops_store),
            notification_admin=admin,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/notifications/deliveries/ndl_failed_1/retry",
        json={"reason": "INC-444: downstream recovered"},
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 202
    assert admin.retried == ["ndl_failed_1"]
    assert ops_store.audits[-1].action == PlatformAuditAction.NOTIFICATION_DELIVERY_RETRY.value


@pytest.mark.unit
def test_notification_test_send_returns_202_with_audit() -> None:
    ops_store = StubOpsStore()
    admin = StubAdminPort()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_REPLAY_ADMIN}),
            ops_store=cast("OpsStorePort", ops_store),
            notification_admin=admin,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/notifications/test",
        json={
            "event_type": "energy.sync.failed",
            "severity": "HIGH",
            "title": "Smoke test",
            "summary": "Verify Slack route",
        },
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 202
    assert len(admin.tested) == 1
    assert ops_store.audits[-1].action == PlatformAuditAction.NOTIFICATION_TEST_SEND.value


@pytest.mark.unit
def test_notifications_endpoints_fail_closed_when_unconfigured() -> None:
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
        ),
    )
    client = TestClient(app)
    resp = client.get("/api/v1/notifications/unread-count", headers={"Authorization": "Bearer tok"})
    assert resp.status_code == 503
    assert resp.json()["detail"]["code"] == "NOTIFICATION_SERVICE_UNAVAILABLE"
