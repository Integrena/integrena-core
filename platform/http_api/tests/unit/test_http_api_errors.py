"""Unit tests for Layer-1 http_api error translation and platform store guard."""

from __future__ import annotations

import pytest
from fastapi import HTTPException

from http_api import (
    ApiHostServices,
    raise_http_for_domain_error,
    require_platform_ops_store,
)
from seedwork import (
    AuthenticationError,
    AuthorizationError,
    ConflictError,
    InternalError,
    NotFoundError,
    RateLimitedError,
    TransientError,
    ValidationError,
)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("error", "expected_status"),
    [
        (ValidationError(code="BAD_INPUT", message="invalid"), 422),
        (NotFoundError(code="MISSING", message="not found"), 404),
        (ConflictError(code="CONFLICT", message="conflict"), 409),
        (AuthenticationError(code="NO_AUTH", message="unauthenticated"), 401),
        (AuthorizationError(code="NO_CAP", message="forbidden"), 403),
        (TransientError(code="DOWN", message="unavailable"), 503),
    ],
)
def test_raise_http_for_domain_error_maps_category_to_status(
    error: ValidationError
    | NotFoundError
    | ConflictError
    | AuthenticationError
    | AuthorizationError
    | TransientError,
    expected_status: int,
) -> None:
    with pytest.raises(HTTPException) as exc_info:
        raise_http_for_domain_error(error)
    assert exc_info.value.status_code == expected_status
    detail = exc_info.value.detail
    assert isinstance(detail, dict)
    assert detail["code"] == error.code


@pytest.mark.unit
def test_raise_http_for_domain_error_sets_www_authenticate_on_401() -> None:
    with pytest.raises(HTTPException) as exc_info:
        raise_http_for_domain_error(AuthenticationError(code="NO_AUTH", message="missing token"))
    assert exc_info.value.headers == {"WWW-Authenticate": "Bearer"}


@pytest.mark.unit
def test_raise_http_for_domain_error_sets_retry_after_header() -> None:
    with pytest.raises(HTTPException) as exc_info:
        raise_http_for_domain_error(
            RateLimitedError(code="LIMITED", message="slow down", retry_after_seconds=2.3)
        )
    assert exc_info.value.status_code == 429
    assert exc_info.value.headers == {"Retry-After": "3"}


@pytest.mark.unit
def test_raise_http_for_domain_error_redacts_500_internal_message() -> None:
    with pytest.raises(HTTPException) as exc_info:
        raise_http_for_domain_error(
            InternalError(code="CRASH", message="db password=supersecret leaked")
        )
    assert exc_info.value.status_code == 500
    detail = exc_info.value.detail
    assert isinstance(detail, dict)
    assert "supersecret" not in str(detail["message"])


@pytest.mark.unit
def test_raise_http_for_domain_error_scrubs_4xx_secret_values() -> None:
    with pytest.raises(HTTPException) as exc_info:
        raise_http_for_domain_error(
            ValidationError(
                code="BAD_ENDPOINT",
                message="Rejected https://user:supersecret@api.example.com",
                remediation_hint="Do not pass Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig",
            )
        )
    assert exc_info.value.status_code == 422
    detail = exc_info.value.detail
    assert isinstance(detail, dict)
    assert "supersecret" not in str(detail["message"])
    assert "eyJhbGciOiJIUzI1NiJ9" not in str(detail["remediation_hint"])


@pytest.mark.unit
def test_require_platform_ops_store_fails_closed_when_unconfigured() -> None:
    host = ApiHostServices(authz_runtime=None, platform_ops_store=None)
    with pytest.raises(HTTPException) as exc_info:
        require_platform_ops_store(host)
    assert exc_info.value.status_code == 503
