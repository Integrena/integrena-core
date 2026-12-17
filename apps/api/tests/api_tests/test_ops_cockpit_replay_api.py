"""HTTP replay & audit-log mutation tests for Energy Operations Cockpit."""

from __future__ import annotations

from pathlib import Path

import pytest

from ._cockpit_app_fixture import CockpitEnv, build_full_cockpit_app


@pytest.fixture
def cockpit_env(tmp_path: Path) -> CockpitEnv:
    return build_full_cockpit_app(tmp_path)


@pytest.mark.unit
def test_operator_can_preview_replay_reprocess_quarantine_cannot_execute_replay(
    cockpit_env: CockpitEnv,
) -> None:
    client, harness, store, temporal_ops, _replay_coord = cockpit_env
    op_headers = {"Authorization": f"Bearer {harness.mint_token('usr_operator')}"}

    preview = client.post(
        "/api/v1/replay/preview",
        headers=op_headers,
        json={
            "target_stage": "STAGE_2_QUARANTINE",
            "target_type": "BATCH",
            "target_id": "ig_bat_001",
            "modified_payload": {"kwh": "13.0"},
        },
    )
    assert preview.status_code == 200
    assert preview.json()["total_record_count"] == 98

    reproc = client.post(
        "/api/v1/batches/ig_bat_001/quarantine/reprocess",
        headers=op_headers,
        json={"reason": "INC-101 registered missing meters"},
    )
    assert reproc.status_code == 202
    assert len(temporal_ops.quarantine_reprocesses) == 1
    assert store.audit_entries[-1].action == "QUARANTINE_REPROCESS"

    denied_exec = client.post(
        "/api/v1/replay/execute",
        headers=op_headers,
        json={
            "target_stage": "STAGE_1_BRONZE_RAW",
            "target_type": "BATCH",
            "target_id": "ig_bat_001",
            "original_trace_id": "ig_trc_100",
            "reason": "INC-102",
        },
    )
    assert denied_exec.status_code == 403


@pytest.mark.unit
def test_replay_endpoints_reject_already_delivered_slice_delivery_409(
    cockpit_env: CockpitEnv,
) -> None:
    client, harness, _store, _temporal_ops, _replay_coord = cockpit_env
    admin_headers = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}

    delivered_slice = client.post(
        "/api/v1/extractions/ig_job_001/slices/ig_slc_done/replay",
        headers=admin_headers,
        json={"reason": "INC-DUP"},
    )
    assert delivered_slice.status_code == 409

    delivered_dlv = client.post(
        "/api/v1/deliveries/ig_dlv_done/replay",
        headers=admin_headers,
        json={"reason": "INC-DUP"},
    )
    assert delivered_dlv.status_code == 409


@pytest.mark.unit
def test_replay_admin_triggers_audited_slice_pipeline_delivery_replays(
    cockpit_env: CockpitEnv,
) -> None:
    client, harness, store, temporal_ops, replay_coord = cockpit_env
    admin_headers = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}
    auditor_headers = {"Authorization": f"Bearer {harness.mint_token('usr_auditor')}"}

    slice_rep = client.post(
        "/api/v1/extractions/ig_job_001/slices/ig_slc_001/replay",
        headers=admin_headers,
        json={"reason": "INC-103 HES recovered"},
    )
    assert slice_rep.status_code == 202
    assert len(temporal_ops.slice_replays) == 1

    surg_rep = client.post(
        "/api/v1/replay/execute",
        headers=admin_headers,
        json={
            "target_stage": "STAGE_1_BRONZE_RAW",
            "target_type": "BATCH",
            "target_id": "ig_bat_001",
            "original_trace_id": "ig_trc_100",
            "reason": "INC-104 re-normalize",
        },
    )
    assert surg_rep.status_code == 202
    assert surg_rep.json()["audit_log_id"].startswith("ig_aud_")

    deliv_rep_1 = client.post(
        "/api/v1/deliveries/ig_dlv_001/replay",
        headers=admin_headers,
        json={"reason": "INC-105 MDM attempt 1"},
    )
    assert deliv_rep_1.status_code == 202

    deliv_rep_2 = client.post(
        "/api/v1/deliveries/ig_dlv_001/replay",
        headers=admin_headers,
        json={"reason": "INC-105 MDM attempt 2", "idempotency_key": "fixed-idem-key"},
    )
    assert deliv_rep_2.status_code == 202
    assert deliv_rep_2.json()["was_idempotency_hit"] is False
    assert deliv_rep_2.json()["audit_log_id"].startswith("ig_aud_")

    # Idempotent retry persists real NERC CIP audit_log intent and returns persisted audit_log_id
    deliv_rep_2_retry = client.post(
        "/api/v1/deliveries/ig_dlv_001/replay",
        headers=admin_headers,
        json={"reason": "INC-105 MDM attempt 2", "idempotency_key": "fixed-idem-key"},
    )
    assert deliv_rep_2_retry.status_code == 202
    assert deliv_rep_2_retry.json()["was_idempotency_hit"] is True
    assert deliv_rep_2_retry.json()["audit_log_id"].startswith("ig_aud_")
    assert len(replay_coord.executed) == 3

    audit_resp = client.get("/api/v1/audit-log?resource_id=ig_dlv_001", headers=auditor_headers)
    assert audit_resp.status_code == 200
    assert audit_resp.json()["total_count"] == 3
    assert audit_resp.json()["items"][0]["metadata"]["org_unit_id"] == "opco_root"

    all_audit = client.get("/api/v1/audit-log", headers=auditor_headers)
    assert all_audit.json()["total_count"] == 5
    actions = {entry["action"] for entry in all_audit.json()["items"]}
    assert actions == {
        "EXTRACTION_SLICE_REPLAY",
        "REPLAY_EXECUTE",
        "DELIVERY_REPLAY",
    }
    assert len(store.audit_entries) == 5
