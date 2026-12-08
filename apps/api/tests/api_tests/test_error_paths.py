"""Unit tests covering API HTTP error mapping (404, 409, 422, 502, 503) and lineage diagnosis states."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from api import ApiRuntime, create_app
from api.routers.errors import raise_http_for_domain_error
from canonical import (
    BatchManifest,
    BatchStatus,
    DeliveryMode,
    DomainError,
    ExtractionJob,
    ExtractionJobStatus,
)
from config import CellSettings

from ._fakes import FakeTemporalOps, InMemoryOpsStore, OidcTestHarness


@pytest.mark.unit
def test_raise_http_for_domain_error_maps_all_status_classes() -> None:
    cases = (
        (DomainError(code="BATCH_MANIFEST_NOT_FOUND", message="err", retryable=False), 404),
        (DomainError(code="TEMPORAL_UNAVAILABLE", message="err", retryable=True), 503),
        (DomainError(code="DUPLICATE_AUDIT_LOG_ID", message="err", retryable=False), 409),
        (DomainError(code="DELIVERY_NOT_REPLAYABLE", message="err", retryable=False), 409),
        (DomainError(code="INVALID_BYTE_RANGE", message="err", retryable=False), 422),
        (DomainError(code="MISSING_REPLAY_REASON", message="err", retryable=False), 422),
        (DomainError(code="QUARANTINE_READ_ERROR", message="err", retryable=False), 502),
        (DomainError(code="PARQUET_BOMB_DETECTED", message="err", retryable=False), 502),
        (DomainError(code="UNKNOWN_CLIENT_BAD_REQUEST", message="err", retryable=False), 400),
    )
    for err, expected_status in cases:
        with pytest.raises(HTTPException) as exc:
            raise_http_for_domain_error(err)
        assert exc.value.status_code == expected_status


@pytest.mark.unit
def test_cockpit_endpoints_return_404_422_503_for_missing_resources_adapters() -> None:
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
    store = InMemoryOpsStore(batches=(clean_batch,), jobs=(failed_job, running_job))
    down_temporal = FakeTemporalOps(fail_progress_query=True)
    runtime = ApiRuntime(
        authz_runtime=harness.authz_runtime,
        ops_store=store,
        temporal_ops=down_temporal,
    )
    client = TestClient(
        create_app(settings=CellSettings.from_env({"INTEGRENA_ENV": "local"}), runtime=runtime)
    )
    viewer_hdr = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    admin_hdr = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}

    assert client.get("/api/v1/extractions/ig_job_missing", headers=viewer_hdr).status_code == 404
    # Completed/failed job does NOT query Temporal
    completed_detail = client.get("/api/v1/extractions/ig_job_fail", headers=viewer_hdr)
    assert completed_detail.status_code == 200
    assert completed_detail.json()["live_progress"] is None
    assert down_temporal.progress_queries == []

    # Running job with Temporal outage degrades gracefully to live_progress=None (not 500!)
    running_detail = client.get("/api/v1/extractions/ig_job_run", headers=viewer_hdr)
    assert running_detail.status_code == 200
    assert running_detail.json()["live_progress"] is None
    assert down_temporal.progress_queries == ["wf-run"]

    # Invalid enum status query param returns 422 instead of silent 200 []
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
    # Unconfigured pipeline_catalog / connection_health fail closed with 503
    assert client.get("/api/v1/pipelines", headers=viewer_hdr).status_code == 503
    assert client.get("/api/v1/connections/health", headers=viewer_hdr).status_code == 503

    assert (
        client.post(
            "/api/v1/replay/preview",
            headers=admin_hdr,
            json={"target_stage": "STAGE_1_BRONZE_RAW", "target_id": "ig_bat_clean"},
        ).status_code
        == 503
    )
    assert (
        client.post(
            "/api/v1/deliveries/ig_dlv_1/replay",
            headers=admin_hdr,
            json={"reason": "INC-1"},
        ).status_code
        == 503
    )

    # Lineage search diagnoses FAILED extraction job as ERROR (never false HEALTHY!)
    fail_lin = client.get("/api/v1/lineage/search?q=corr-fail", headers=viewer_hdr)
    assert fail_lin.status_code == 200
    assert fail_lin.json()["diagnosis"]["severity"] == "ERROR"

    miss_lin = client.get("/api/v1/lineage/search?q=does-not-exist", headers=viewer_hdr)
    assert miss_lin.status_code == 200
    assert miss_lin.json()["diagnosis"]["severity"] == "INFO"

    ok_lin = client.get("/api/v1/lineage/search?q=ig_bat_clean", headers=viewer_hdr)
    assert ok_lin.status_code == 200
    assert ok_lin.json()["diagnosis"]["severity"] == "HEALTHY"
