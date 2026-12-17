"""HTTP replay mutation tests for Energy Operations Cockpit (quarantine reprocess, slice replay)."""

from __future__ import annotations

import pytest

from ._energy_fakes import EnergyCockpitEnv, build_energy_cockpit_app


@pytest.fixture
def cockpit_env() -> EnergyCockpitEnv:
    return build_energy_cockpit_app()


@pytest.mark.unit
def test_operator_can_reprocess_quarantine_cannot_replay_extraction_slice(
    cockpit_env: EnergyCockpitEnv,
) -> None:
    client, harness, _energy_store, platform_store, temporal_ops = cockpit_env
    op_headers = {"Authorization": f"Bearer {harness.mint_token('usr_operator')}"}

    reproc = client.post(
        "/api/v1/batches/ig_bat_001/quarantine/reprocess",
        headers=op_headers,
        json={"reason": "INC-101 registered missing meters"},
    )
    assert reproc.status_code == 202
    assert reproc.json()["audit_log_id"].startswith("ig_aud_")
    assert len(temporal_ops.quarantine_reprocesses) == 1
    assert platform_store.audit_entries[-1].action == "QUARANTINE_REPROCESS"

    denied_slice = client.post(
        "/api/v1/extractions/ig_job_001/slices/ig_slc_001/replay",
        headers=op_headers,
        json={"reason": "INC-102"},
    )
    assert denied_slice.status_code == 403


@pytest.mark.unit
def test_slice_replay_endpoint_rejects_already_delivered_slice_409(
    cockpit_env: EnergyCockpitEnv,
) -> None:
    client, harness, _energy_store, _platform_store, _temporal_ops = cockpit_env
    admin_headers = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}

    delivered_slice = client.post(
        "/api/v1/extractions/ig_job_001/slices/ig_slc_done/replay",
        headers=admin_headers,
        json={"reason": "INC-DUP"},
    )
    assert delivered_slice.status_code == 409


@pytest.mark.unit
def test_replay_admin_triggers_audited_extraction_slice_replay(
    cockpit_env: EnergyCockpitEnv,
) -> None:
    client, harness, _energy_store, platform_store, temporal_ops = cockpit_env
    admin_headers = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}

    slice_rep = client.post(
        "/api/v1/extractions/ig_job_001/slices/ig_slc_001/replay",
        headers=admin_headers,
        json={"reason": "INC-103 HES recovered"},
    )
    assert slice_rep.status_code == 202
    body = slice_rep.json()
    assert body["job_id"] == "ig_job_001"
    assert body["slice_id"] == "ig_slc_001"
    assert body["audit_log_id"].startswith("ig_aud_")
    assert len(temporal_ops.slice_replays) == 1
    assert len(platform_store.audit_entries) == 1
    assert platform_store.audit_entries[0].action == "EXTRACTION_SLICE_REPLAY"
    assert platform_store.audit_entries[0].metadata["org_unit_id"] == "opco_root"
