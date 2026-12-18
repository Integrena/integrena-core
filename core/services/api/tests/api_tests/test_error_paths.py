"""Unit tests covering Layer-1 HTTP error mapping (401-503) and unconfigured platform 503 checks."""

from __future__ import annotations

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from api import ApiRuntime, create_app
from config import RuntimeSettings
from http_api import raise_http_for_domain_error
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

from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness


@pytest.mark.unit
def test_raise_http_for_domain_error_maps_all_status_classes() -> None:
    cases: tuple[tuple[DomainError, int], ...] = (
        (ValidationError(code="INVALID_BYTE_RANGE", message="err"), 422),
        (NotFoundError(code="RESOURCE_NOT_FOUND", message="err"), 404),
        (ConflictError(code="DUPLICATE_AUDIT_LOG_ID", message="err"), 409),
        (AuthenticationError(code="OIDC_TOKEN_INVALID", message="err"), 401),
        (AuthorizationError(code="AUTHZ_FORBIDDEN", message="err"), 403),
        (PayloadTooLargeError(code="PAYLOAD_TOO_LARGE", message="err"), 413),
        (RateLimitedError(code="RATE_LIMITED", message="err", retry_after_seconds=12.5), 429),
        (TransientError(code="TEMPORAL_UNAVAILABLE", message="err"), 503),
        (UpstreamFailureError(code="UPSTREAM_READ_ERROR", message="err"), 502),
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
def test_platform_endpoints_fail_closed_503_when_adapters_unconfigured() -> None:
    harness = OidcTestHarness()
    runtime = ApiRuntime(
        authz_runtime=harness.authz_runtime,
        platform_ops_store=InMemoryPlatformOpsStore(),
    )
    client = TestClient(
        create_app(
            settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
            runtime=runtime,
            manifests=(),
        )
    )
    viewer_hdr = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    admin_hdr = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}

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
