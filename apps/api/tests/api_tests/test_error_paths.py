"""Unit tests covering API HTTP error mapping (404, 409, 422, 502, 503) and lineage diagnosis states."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from api import ApiRuntime, create_app
from api.routers.errors import raise_http_for_domain_error
from config import CellSettings
from energy_canonical import (
    BatchManifest,
    BatchStatus,
    DeliveryMode,
    ExtractionJob,
    ExtractionJobStatus,
)
from seedwork import (
    AuthenticationError,
    AuthorizationError,
    ConflictError,
    DomainError,
    InternalError,
    NotFoundError,
    PayloadTooLargeError,
    RateLimitedError,
    TransientError,
    UpstreamFailureError,
    ValidationError,
)

from ._fakes import FakeTemporalOps, InMemoryOpsStore, OidcTestHarness


@pytest.mark.unit
def test_raise_http_for_domain_error_maps_all_status_classes() -> None:
    cases: tuple[tuple[DomainError, int], ...] = (
        (ValidationError(code="INVALID_BYTE_RANGE", message="err"), 422),
        (NotFoundError(code="BATCH_MANIFEST_NOT_FOUND", message="err"), 404),
        (ConflictError(code="DUPLICATE_AUDIT_LOG_ID", message="err"), 409),
        (AuthenticationError(code="OIDC_TOKEN_INVALID", message="err"), 401),
        (AuthorizationError(code="AUTHZ_FORBIDDEN", message="err"), 403),
        (PayloadTooLargeError(code="PAYLOAD_TOO_LARGE", message="err"), 413),
        (RateLimitedError(code="RATE_LIMITED", message="err", retry_after_seconds=12.5), 429),
        (TransientError(code="TEMPORAL_UNAVAILABLE", message="err"), 503),
        (UpstreamFailureError(code="QUARANTINE_READ_ERROR", message="err"), 502),
        (InternalError(code="UNEXPECTED_INTERNAL", message="err"), 500),
    )
    for err, expected_status in cases:
        with pytest.raises(HTTPException) as exc:
            raise_http_for_domain_error(err)
        assert exc.value.status_code == expected_status


@pytest.mark.unit
def test_raise_http_for_domain_error_sets_retry_after_header_on_rate_limit() -> None:
    err = RateLimitedError(code="HTTP_429", message="slow down", retry_after_seconds=14.2)
    with pytest.raises(HTTPException) as exc:
        raise_http_for_domain_error(err)
    assert exc.value.status_code == 429
    assert exc.value.headers == {"Retry-After": "15"}


@pytest.mark.unit
def test_raise_http_for_domain_error_sets_www_authenticate_on_401() -> None:
    err = AuthenticationError(code="OIDC_TOKEN_EXPIRED", message="Token expired.")
    with pytest.raises(HTTPException) as exc:
        raise_http_for_domain_error(err)
    assert exc.value.status_code == 401
    assert exc.value.headers == {"WWW-Authenticate": "Bearer"}


@pytest.mark.unit
def test_raise_http_for_domain_error_masks_internal_500_details() -> None:
    err = InternalError(
        code="CIPHER_MISCONFIGURED",
        message="Missing INTEGRENA_TOKEN_CIPHER_KEY secret value",
        remediation_hint="Set INTEGRENA_TOKEN_CIPHER_KEY in pod env",
    )
    with pytest.raises(HTTPException) as exc:
        raise_http_for_domain_error(err)
    assert exc.value.status_code == 500
    assert isinstance(exc.value.detail, dict)
    assert exc.value.detail["code"] == "CIPHER_MISCONFIGURED"
    assert "INTEGRENA_TOKEN_CIPHER_KEY" not in str(exc.value.detail["message"])
    assert "INTEGRENA_TOKEN_CIPHER_KEY" not in str(exc.value.detail["remediation_hint"])


@pytest.mark.unit
def test_raise_http_for_domain_error_clamps_zero_retry_after_to_one() -> None:
    err = RateLimitedError(code="HTTP_429", message="slow down", retry_after_seconds=0.0)
    with pytest.raises(HTTPException) as exc:
        raise_http_for_domain_error(err)
    assert exc.value.status_code == 429
    assert exc.value.headers == {"Retry-After": "1"}


@pytest.mark.unit
def test_raise_http_for_domain_error_scrubs_credentials_from_502_503() -> None:
    for err, expected_status in (
        (
            UpstreamFailureError(
                code="UPSTREAM_ERR",
                message="Remote rejected Bearer super-secret-jwt-token",
                remediation_hint="Check https://admin:raw-api-secret@idp.utility.test/token",
            ),
            502,
        ),
        (
            TransientError(
                code="TRANSIENT_ERR",
                message="Connection failed for postgresql://svc:db-secret-pass@db.internal:5432/cell",
                remediation_hint="Verify authorization: Bearer another-secret-token",
            ),
            503,
        ),
    ):
        with pytest.raises(HTTPException) as exc:
            raise_http_for_domain_error(err)
        assert exc.value.status_code == expected_status
        assert isinstance(exc.value.detail, dict)
        rendered = f"{exc.value.detail['message']} {exc.value.detail['remediation_hint']}"
        assert "super-secret-jwt-token" not in rendered
        assert "raw-api-secret" not in rendered
        assert "db-secret-pass" not in rendered
        assert "another-secret-token" not in rendered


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
