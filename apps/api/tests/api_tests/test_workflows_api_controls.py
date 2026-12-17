"""SRP API tests for /api/v1/workflows and schedule control mutations, audit-first, and RBAC."""

from __future__ import annotations

from typing import cast

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime, OpsStorePort
from audit import PlatformAuditAction
from authz import PlatformCapability
from config import CellSettings

from ._workflow_test_fakes import StubAuthzRuntime, StubOpsStore, StubWorkflowOps


@pytest.mark.unit
def test_workflows_slash_id_supports_detail_cancel_terminate() -> None:
    wf_ops = StubWorkflowOps()
    ops_store = StubOpsStore()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime(
                {
                    PlatformCapability.OPS_VIEWER,
                    PlatformCapability.OPS_OPERATOR,
                    PlatformCapability.OPS_REPLAY_ADMIN,
                }
            ),
            ops_store=cast("OpsStorePort", ops_store),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)

    detail_resp = client.get(
        "/api/v1/workflows/sync/sap/meter:001", headers={"Authorization": "Bearer tok"}
    )
    assert detail_resp.status_code == 200
    assert detail_resp.json()["summary"]["workflow_id"] == "sync/sap/meter:001"

    cancel_resp = client.post(
        "/api/v1/workflows/sync/sap/meter:001/cancel",
        json={"reason": "INC-100: operator halt"},
        headers={"Authorization": "Bearer tok"},
    )
    assert cancel_resp.status_code == 200
    assert wf_ops.canceled == [("sync/sap/meter:001", "INC-100: operator halt")]
    assert ops_store.audits[-1].action == PlatformAuditAction.WORKFLOW_CANCEL.value

    term_resp = client.post(
        "/api/v1/workflows/sync/sap/meter:001/terminate",
        json={"reason": "INC-101: emergency terminate"},
        headers={"Authorization": "Bearer tok"},
    )
    assert term_resp.status_code == 200
    assert wf_ops.terminated == [("sync/sap/meter:001", "INC-101: emergency terminate")]
    assert ops_store.audits[-1].action == PlatformAuditAction.WORKFLOW_TERMINATE.value


@pytest.mark.unit
def test_workflow_cancel_rejects_whitespace_reason_before_mutation() -> None:
    wf_ops = StubWorkflowOps()
    ops_store = StubOpsStore()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_OPERATOR}),
            ops_store=cast("OpsStorePort", ops_store),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/workflows/wf-1/cancel",
        json={"reason": "        "},
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 422
    assert wf_ops.canceled == []
    assert ops_store.audits == []


@pytest.mark.unit
def test_workflow_cancel_rejects_invalid_run_id_before_audit() -> None:
    wf_ops = StubWorkflowOps()
    ops_store = StubOpsStore()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_OPERATOR}),
            ops_store=cast("OpsStorePort", ops_store),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/workflows/wf-1/cancel",
        json={"reason": "INC-200: invalid run id", "run_id": "bad run/id!"},
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 422
    assert resp.json()["detail"]["code"] == "INVALID_RUN_ID"
    assert wf_ops.canceled == []
    assert ops_store.audits == []


@pytest.mark.unit
def test_workflow_cancel_fails_closed_when_audit_write_fails() -> None:
    wf_ops = StubWorkflowOps()
    ops_store = StubOpsStore(fail_audit=True)
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_OPERATOR}),
            ops_store=cast("OpsStorePort", ops_store),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/workflows/wf-1/cancel",
        json={"reason": "INC-555: graceful stop"},
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 503
    assert wf_ops.canceled == []


@pytest.mark.unit
def test_schedule_get_control_path_returns_405_with_allow_post() -> None:
    wf_ops = StubWorkflowOps()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)
    resp = client.get(
        "/api/v1/workflows/schedules/sched-1/pause",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 405
    assert resp.headers.get("allow") == "POST"


@pytest.mark.unit
def test_workflow_get_cancel_path_returns_405_with_allow_post() -> None:
    wf_ops = StubWorkflowOps()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)
    resp = client.get(
        "/api/v1/workflows/wf-1/cancel",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 405
    assert resp.headers.get("allow") == "POST"


@pytest.mark.unit
def test_workflow_post_schedules_cancel_path_returns_404() -> None:
    wf_ops = StubWorkflowOps()
    ops_store = StubOpsStore()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_OPERATOR}),
            ops_store=cast("OpsStorePort", ops_store),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/workflows/schedules/sched-1/cancel",
        json={"reason": "INC-300: wrong path"},
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 404
    assert wf_ops.canceled == []
    assert ops_store.audits == []


@pytest.mark.unit
def test_schedule_trigger_audits_before_executing() -> None:
    wf_ops = StubWorkflowOps()
    ops_store = StubOpsStore()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_OPERATOR}),
            ops_store=cast("OpsStorePort", ops_store),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/workflows/schedules/sched-1/trigger",
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 202
    assert wf_ops.triggered == ["sched-1"]
    assert len(ops_store.audits) == 1
    assert ops_store.audits[0].action == PlatformAuditAction.SCHEDULE_TRIGGER.value


@pytest.mark.unit
def test_workflow_terminate_forbids_operator_without_replay_admin() -> None:
    wf_ops = StubWorkflowOps()
    ops_store = StubOpsStore()
    app = create_app(
        CellSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_OPERATOR}),
            ops_store=cast("OpsStorePort", ops_store),
            workflow_ops=wf_ops,
        ),
    )
    client = TestClient(app)
    resp = client.post(
        "/api/v1/workflows/wf-1/terminate",
        json={"reason": "Emergency incident stop"},
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 403
    assert wf_ops.terminated == []
