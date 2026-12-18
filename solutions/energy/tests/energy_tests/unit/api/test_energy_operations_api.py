"""API tests for Energy Operations calendar events and command batch cancellation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from energy.entities.models import (
    CommandResponseMode,
    CommandTransport,
    DeviceCommandBatch,
    DeviceCommandBatchStatus,
    DeviceCommandType,
    EnergyAuditAction,
)

from ._energy_fakes import (
    InMemoryEnergyOpsStore,
    InMemoryPlatformOpsStore,
    build_energy_operations_client,
    build_energy_test_app,
)


@pytest.mark.unit
def test_calendar_event_crud_lifecycle() -> None:
    client, harness, _energy_store, platform_store, _, _, _ = build_energy_operations_client()
    op_tok = harness.mint_token("usr_operator")

    created = client.post(
        "/api/v1/energy/calendar",
        json={
            "event_date": "2026-07-04",
            "kind": "WEATHER_MORATORIUM",
            "name": "Heatwave Moratorium",
            "scope_feeder_id": "FDR-WEST-01",
            "reason": "NWS Heat Advisory",
        },
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert created.status_code == 201
    event_id = created.json()["id"]

    listed = client.get(
        "/api/v1/energy/calendar",
        params={"start_date": "2026-07-01", "end_date": "2026-07-31"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert listed.status_code == 200
    assert len(listed.json()["items"]) == 1
    assert listed.json()["items"][0]["scope_feeder_id"] == "FDR-WEST-01"

    admin_tok = harness.mint_token("usr_replay_admin")
    forbidden_cal_del = client.delete(
        f"/api/v1/energy/calendar/{event_id}",
        params={"reason": "Heat advisory lifted"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert forbidden_cal_del.status_code == 403

    deleted = client.delete(
        f"/api/v1/energy/calendar/{event_id}",
        params={"reason": "Heat advisory lifted"},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert deleted.status_code == 200
    assert deleted.json()["deleted"] is True

    missing = client.delete(
        f"/api/v1/energy/calendar/{event_id}",
        params={"reason": "Duplicate delete"},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert missing.status_code == 404
    actions = {e.action for e in platform_store.audit_entries}
    assert EnergyAuditAction.CALENDAR_EVENT_CREATE.value in actions
    assert EnergyAuditAction.CALENDAR_EVENT_DELETE.value in actions


@pytest.mark.unit
def test_cancel_command_batch_signals_temporal_workflow() -> None:
    (
        client,
        harness,
        energy_store,
        platform_store,
        _,
        cmd_repo,
        dispatcher,
    ) = build_energy_operations_client()
    op_tok = harness.mint_token("usr_operator")
    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-B-10",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=2,
        temporal_workflow_id="cmd-disconnect-wf-10",
        now_utc=now,
    ).unwrap()
    cmd_repo.batches[batch.id] = batch
    energy_store.device_command_batches[batch.id] = batch

    listed = client.get(
        "/api/v1/energy/command-batches",
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert listed.status_code == 200
    assert listed.json()["total_count"] == 1

    cancelled = client.post(
        f"/api/v1/energy/command-batches/{batch.id}/cancel",
        json={"reason": "Emergency storm halt"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert cancelled.status_code == 200
    assert cancelled.json()["signal_delivered"] is True
    assert dispatcher.signals == [
        (
            "cmd-disconnect-wf-10",
            "cancel_batch",
            {"reason": "Emergency storm halt", "requested_by": "usr_operator"},
        )
    ]
    assert any(
        e.action == EnergyAuditAction.DISCONNECT_BATCH_CANCEL.value
        for e in platform_store.audit_entries
    )

    terminal_batch = batch.transition(
        status=DeviceCommandBatchStatus.COMPLETED,
        succeeded_count=2,
        completed_at_utc=now + timedelta(minutes=1),
    ).unwrap()
    cmd_repo.batches[batch.id] = terminal_batch
    conflict = client.post(
        f"/api/v1/energy/command-batches/{batch.id}/cancel",
        json={"reason": "Too late"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert conflict.status_code == 409


@pytest.mark.unit
def test_energy_operations_router_returns_503_when_unavailable() -> None:
    _, harness, _, _, _, _, _ = build_energy_operations_client()
    viewer_tok = harness.mint_token("usr_viewer")
    op_tok = harness.mint_token("usr_operator")
    unavail_app = build_energy_test_app(
        authz_runtime=harness.authz_runtime,
        energy_ops_store=InMemoryEnergyOpsStore(),
        platform_ops_store=InMemoryPlatformOpsStore(),
        disconnect_policy_repo=None,
        device_command_repo=None,
    )
    unavail_client = TestClient(unavail_app)
    assert (
        unavail_client.get(
            "/api/v1/energy/calendar",
            headers={"Authorization": f"Bearer {viewer_tok}"},
        ).status_code
        == 503
    )
    assert (
        unavail_client.post(
            "/api/v1/energy/command-batches/dbat_1/cancel",
            json={"reason": "Unavailable test"},
            headers={"Authorization": f"Bearer {op_tok}"},
        ).status_code
        == 503
    )


@pytest.mark.unit
def test_cancel_command_batch_rejects_blank_reason_before_signalling() -> None:
    (
        client,
        harness,
        energy_store,
        platform_store,
        _,
        cmd_repo,
        dispatcher,
    ) = build_energy_operations_client()
    op_tok = harness.mint_token("usr_operator")
    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-B-BLANK",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="cmd-disconnect-wf-blank",
        now_utc=now,
    ).unwrap()
    cmd_repo.batches[batch.id] = batch
    energy_store.device_command_batches[batch.id] = batch

    resp = client.post(
        f"/api/v1/energy/command-batches/{batch.id}/cancel",
        json={"reason": "     "},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert resp.status_code == 422
    assert dispatcher.signals == []
    assert platform_store.audit_entries == []


@pytest.mark.unit
def test_cancel_command_batch_returns_409_when_workflow_not_running() -> None:
    client, harness, energy_store, _, _, cmd_repo, dispatcher = build_energy_operations_client()
    dispatcher.signal_delivered = False
    op_tok = harness.mint_token("usr_operator")
    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-B-GONE",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="cmd-disconnect-wf-gone",
        now_utc=now,
    ).unwrap()
    cmd_repo.batches[batch.id] = batch
    energy_store.device_command_batches[batch.id] = batch

    resp = client.post(
        f"/api/v1/energy/command-batches/{batch.id}/cancel",
        json={"reason": "Emergency storm halt"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert resp.status_code == 409
    assert resp.json()["detail"]["code"] == "COMMAND_BATCH_WORKFLOW_NOT_RUNNING"
