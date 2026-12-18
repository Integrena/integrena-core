"""Unit tests for Energy Cockpit HTTP error paths, Temporal degradation, and lineage diagnosis."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from energy.entities.models import (
    BatchManifest,
    BatchStatus,
    DeliveryMode,
    ExtractionJob,
    ExtractionJobStatus,
    OpsHealthMetricsSnapshot,
)

from ._energy_fakes import (
    FakeEnergyTemporalOps,
    InMemoryEnergyOpsStore,
    InMemoryPlatformOpsStore,
    OidcTestHarness,
    build_energy_test_app,
)


def _build_error_env() -> tuple[TestClient, OidcTestHarness, FakeEnergyTemporalOps]:
    now = datetime.now(UTC)
    clean_batch = BatchManifest(
        id="ig_bat_clean",
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-1",
        correlation_id="corr-clean",
        bronze_uri="bronze/clean.xml",
        bronze_sha256=hashlib.sha256(b"clean").hexdigest(),
        bronze_bytes=5,
        raw_row_count=10,
        valid_row_count=10,
        quarantined_row_count=0,
        duplicate_row_count=0,
        status=BatchStatus.NORMALIZED,
        received_at_utc=now,
        normalized_at_utc=now,
    )
    failed_job = ExtractionJob(
        id="ig_job_fail",
        correlation_id="corr-fail",
        temporal_workflow_id="wf-fail",
        requested_by_system="oracle_mdm",
        range_start_utc=now - timedelta(hours=1),
        range_end_utc=now,
        delivery_mode=DeliveryMode.STREAMING,
        total_slices=1,
        completed_slices=0,
        failed_slices=1,
        status=ExtractionJobStatus.FAILED,
        created_at_utc=now - timedelta(hours=1),
        completed_at_utc=now,
    )
    running_job = ExtractionJob(
        id="ig_job_run",
        correlation_id="corr-run",
        temporal_workflow_id="wf-run",
        requested_by_system="oracle_mdm",
        range_start_utc=now - timedelta(hours=1),
        range_end_utc=now,
        delivery_mode=DeliveryMode.STREAMING,
        total_slices=1,
        completed_slices=0,
        failed_slices=0,
        status=ExtractionJobStatus.RUNNING,
        created_at_utc=now - timedelta(hours=1),
    )
    harness = OidcTestHarness()
    energy_store = InMemoryEnergyOpsStore(batches=(clean_batch,), jobs=(failed_job, running_job))
    down_temporal = FakeEnergyTemporalOps(fail_progress_query=True)
    app = build_energy_test_app(
        authz_runtime=harness.authz_runtime,
        energy_ops_store=energy_store,
        platform_ops_store=InMemoryPlatformOpsStore(),
        temporal_ops=down_temporal,
    )
    return TestClient(app), harness, down_temporal


@pytest.mark.unit
def test_extractions_returns_404_missing_degrades_gracefully_on_temporal_outage() -> None:
    client, harness, down_temporal = _build_error_env()
    viewer_hdr = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}

    assert client.get("/api/v1/extractions/ig_job_missing", headers=viewer_hdr).status_code == 404

    completed_detail = client.get("/api/v1/extractions/ig_job_fail", headers=viewer_hdr)
    assert completed_detail.status_code == 200
    assert completed_detail.json()["live_progress"] is None
    assert down_temporal.progress_queries == []

    running_detail = client.get("/api/v1/extractions/ig_job_run", headers=viewer_hdr)
    assert running_detail.status_code == 200
    assert running_detail.json()["live_progress"] is None
    assert down_temporal.progress_queries == ["wf-run"]


@pytest.mark.unit
def test_batches_returns_422_invalid_status_404_missing_503_unconfigured_storage() -> None:
    client, harness, _down_temporal = _build_error_env()
    viewer_hdr = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}

    assert client.get("/api/v1/batches?status=NOT_A_STATUS", headers=viewer_hdr).status_code == 422
    assert (
        client.get("/api/v1/batches/ig_bat_missing/quarantine", headers=viewer_hdr).status_code
        == 404
    )
    assert (
        client.get("/api/v1/batches/ig_bat_clean/quarantine", headers=viewer_hdr).json()[
            "total_count"
        ]
        == 0
    )
    assert (
        client.get("/api/v1/batches/ig_bat_clean/raw-snippet", headers=viewer_hdr).status_code
        == 503
    )


@pytest.mark.unit
def test_lineage_search_classifies_error_info_healthy_states() -> None:
    client, harness, _down_temporal = _build_error_env()
    viewer_hdr = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}

    fail_lin = client.get("/api/v1/lineage/search?q=corr-fail", headers=viewer_hdr)
    assert fail_lin.status_code == 200
    assert fail_lin.json()["diagnosis"]["severity"] == "ERROR"

    miss_lin = client.get("/api/v1/lineage/search?q=does-not-exist", headers=viewer_hdr)
    assert miss_lin.status_code == 200
    assert miss_lin.json()["diagnosis"]["severity"] == "INFO"

    ok_lin = client.get("/api/v1/lineage/search?q=ig_bat_clean", headers=viewer_hdr)
    assert ok_lin.status_code == 200
    assert ok_lin.json()["diagnosis"]["severity"] == "HEALTHY"


@pytest.mark.unit
@pytest.mark.parametrize("path", ["/api/v1/batches", "/api/v1/extractions", "/api/v1/meter-events"])
def test_energy_list_endpoints_reject_naive_from_utc_with_422(path: str) -> None:
    harness = OidcTestHarness()
    app = build_energy_test_app(
        authz_runtime=harness.authz_runtime,
        energy_ops_store=InMemoryEnergyOpsStore(),
        platform_ops_store=InMemoryPlatformOpsStore(),
    )
    client = TestClient(app)
    resp = client.get(
        f"{path}?from_utc=2026-06-01T12:00:00",
        headers={"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"},
    )
    assert resp.status_code == 422


@pytest.mark.unit
def test_health_overview_sqlalchemy_error_returns_structured_503() -> None:
    class _BrokenEnergyOpsStore(InMemoryEnergyOpsStore):
        async def get_24h_health_metrics(self, *, since_utc: datetime) -> OpsHealthMetricsSnapshot:
            _ = since_utc
            raise OperationalError("SELECT 1", {}, Exception("connection refused"))

    harness = OidcTestHarness()
    app = build_energy_test_app(
        authz_runtime=harness.authz_runtime,
        energy_ops_store=_BrokenEnergyOpsStore(),
        platform_ops_store=InMemoryPlatformOpsStore(),
    )
    client = TestClient(app, raise_server_exceptions=False)
    resp = client.get(
        "/api/v1/health/overview",
        headers={"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"},
    )
    assert resp.status_code == 503
    assert resp.json()["detail"]["code"] == "OPS_STORE_UNAVAILABLE"
