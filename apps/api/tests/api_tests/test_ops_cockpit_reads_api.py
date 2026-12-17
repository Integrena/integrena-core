"""HTTP read-endpoint tests for Energy Operations Cockpit (health, pipelines, batches, events, certs)."""

from __future__ import annotations

from pathlib import Path

import pytest

from api import CertExpiryStatus

from ._cockpit_app_fixture import CockpitEnv, build_full_cockpit_app


@pytest.fixture
def cockpit_env(tmp_path: Path) -> CockpitEnv:
    return build_full_cockpit_app(tmp_path)


@pytest.mark.unit
def test_health_overview_returns_24h_completeness_backlog(cockpit_env: CockpitEnv) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    overview = client.get("/api/v1/health/overview", headers=headers)
    assert overview.status_code == 200
    assert overview.json()["interval_completeness_pct"] == 98.18
    assert overview.json()["open_meter_events"] == 1
    assert overview.json()["failed_deliveries_24h"] == 1


@pytest.mark.unit
def test_pipelines_endpoint_returns_topology_live_stage_counts(cockpit_env: CockpitEnv) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    pipelines = client.get("/api/v1/pipelines", headers=headers)
    assert pipelines.status_code == 200
    assert pipelines.json()["items"][0]["pipeline_id"] == "energy.mdm_hes_extract"
    assert pipelines.json()["items"][0]["stages"][0]["processed_24h"] == 100


@pytest.mark.unit
def test_extractions_endpoints_return_filtered_list_live_progress(cockpit_env: CockpitEnv) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    ext_list = client.get(
        "/api/v1/extractions?requested_by_system=oracle_mdm&hes_vendor=landis_gyr",
        headers=headers,
    )
    assert ext_list.status_code == 200
    assert ext_list.json()["total_count"] == 1
    assert len(ext_list.json()["items"]) == 1

    ext_detail = client.get("/api/v1/extractions/ig_job_001", headers=headers)
    assert ext_detail.status_code == 200
    assert ext_detail.json()["live_progress"]["dispatched_slices"] == 2
    assert len(ext_detail.json()["slices"]) == 2


@pytest.mark.unit
def test_batches_endpoints_serve_plain_gzip_bronze_snippets(cockpit_env: CockpitEnv) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    batches = client.get("/api/v1/batches?hes_vendor=landis_gyr", headers=headers)
    assert batches.status_code == 200
    assert batches.json()["total_count"] == 1
    assert batches.json()["items"][0]["is_zero_loss_balanced"] is True

    snippet = client.get(
        "/api/v1/batches/ig_bat_001/raw-snippet?offset=0&length=22", headers=headers
    )
    assert snippet.status_code == 200
    assert snippet.json()["content_utf8"] == "<MeterReadingDocument>"

    gz_snippet = client.get(
        "/api/v1/batches/ig_bat_gz/raw-snippet?offset=0&length=22", headers=headers
    )
    assert gz_snippet.status_code == 200
    assert gz_snippet.json()["content_utf8"] == "<MeterReadingDocument>"


@pytest.mark.unit
def test_batch_quarantine_endpoint_filters_reason_code_enriches_hints(
    cockpit_env: CockpitEnv,
) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    quarantine = client.get(
        "/api/v1/batches/ig_bat_001/quarantine?reason_code=UNKNOWN_METER_ASSET",
        headers=headers,
    )
    assert quarantine.status_code == 200
    q_body = quarantine.json()
    assert q_body["total_count"] == 1
    row = q_body["rows"][0]
    assert row["meter_serial"] == "M-Q-1"
    assert row["interval_start_utc"] == "2026-06-01T00:00:00Z"
    assert row["detail"] == "Meter not found"
    assert row["raw_byte_offset"] == 128
    assert row["raw_byte_length"] == 64
    assert "MeterAsset" in row["remediation_hint"]


@pytest.mark.unit
def test_meter_events_deliveries_list_endpoints_apply_filters(cockpit_env: CockpitEnv) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    events = client.get(
        "/api/v1/meter-events?event_category=OUTAGE&feeder_id=FDR-7", headers=headers
    )
    assert events.status_code == 200
    assert events.json()["total_count"] == 1
    assert events.json()["items"][0]["meter_serial"] == "M-100"

    deliveries = client.get("/api/v1/deliveries?target_system=oracle_mdm", headers=headers)
    assert deliveries.status_code == 200
    assert deliveries.json()["total_count"] == 2


@pytest.mark.unit
def test_connections_health_classifies_x509_cert_expiry_thresholds(cockpit_env: CockpitEnv) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    conns = client.get("/api/v1/connections/health", headers=headers)
    assert conns.status_code == 200
    cert_statuses = {item["connection_id"]: item["cert_status"] for item in conns.json()["items"]}
    assert cert_statuses == {
        "lg-east": CertExpiryStatus.HEALTHY.value,
        "itron-west": CertExpiryStatus.WARNING.value,
        "sap-isu": CertExpiryStatus.CRITICAL.value,
        "legacy-oms": CertExpiryStatus.EXPIRED.value,
        "future-cert": CertExpiryStatus.ERROR.value,
        "missing-cert": CertExpiryStatus.ERROR.value,
    }


@pytest.mark.unit
def test_meter_events_endpoint_filters_by_severity(cockpit_env: CockpitEnv) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    viewer_headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}

    matched = client.get("/api/v1/meter-events?severity=FEEDER", headers=viewer_headers)
    assert matched.status_code == 200
    matched_body = matched.json()
    assert matched_body["total_count"] == 1
    assert matched_body["items"][0]["details_json"] == {
        "voltage_v": 0.0,
        "phases": ["A", "B"],
        "meta": {"code": "3.26.0.85"},
    }

    unmatched = client.get("/api/v1/meter-events?severity=SINGLE_METER", headers=viewer_headers)
    assert unmatched.status_code == 200
    assert unmatched.json()["total_count"] == 0


@pytest.mark.unit
def test_meter_events_endpoint_enforces_enum_validation(cockpit_env: CockpitEnv) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    viewer_headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    assert (
        client.get("/api/v1/meter-events?event_category=BOGUS", headers=viewer_headers).status_code
        == 422
    )
    assert (
        client.get("/api/v1/meter-events?severity=BOGUS", headers=viewer_headers).status_code == 422
    )


@pytest.mark.unit
def test_meter_events_endpoint_enforces_rbac_denial(cockpit_env: CockpitEnv) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    no_roles_headers = {"Authorization": f"Bearer {harness.mint_token('usr_no_roles')}"}
    assert client.get("/api/v1/meter-events", headers=no_roles_headers).status_code == 403
    unknown_headers = {"Authorization": f"Bearer {harness.mint_token('usr_unprivileged')}"}
    assert client.get("/api/v1/meter-events", headers=unknown_headers).status_code == 401


@pytest.mark.unit
def test_meter_events_endpoint_rejects_inverted_time_range(cockpit_env: CockpitEnv) -> None:
    client, harness, _store, _temporal, _replay = cockpit_env
    viewer_headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}

    inverted = client.get(
        "/api/v1/meter-events?from_utc=2026-12-09T00:00:00Z&to_utc=2026-12-08T00:00:00Z",
        headers=viewer_headers,
    )
    assert inverted.status_code == 422
