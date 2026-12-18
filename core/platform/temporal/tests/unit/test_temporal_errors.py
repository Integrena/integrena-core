"""Pure unit tests for platform.temporal.errors.raise_temporal_for_domain_error."""

from __future__ import annotations

from datetime import timedelta
from types import MappingProxyType
from typing import ClassVar

import pytest
from temporalio.exceptions import ApplicationError

from seedwork import (
    AuthenticationError,
    AuthorizationError,
    ConflictError,
    DomainError,
    ErrorCategory,
    InternalError,
    NotFoundError,
    PayloadTooLargeError,
    RateLimitedError,
    TransientError,
    UpstreamFailureError,
    ValidationError,
)
from temporal import raise_temporal_for_domain_error


@pytest.mark.unit
@pytest.mark.parametrize(
    "err",
    [
        ValidationError(code="INVALID_PAYLOAD", message="Bad field"),
        NotFoundError(code="METER_NOT_FOUND", message="No meter"),
        ConflictError(code="IDEMPOTENCY_MISMATCH", message="Conflict"),
        AuthenticationError(code="AUTH_EXPIRED", message="Expired token"),
        AuthorizationError(code="AUTH_FORBIDDEN", message="Denied"),
        PayloadTooLargeError(code="TOO_LARGE", message="Payload exceeds limit"),
        UpstreamFailureError(code="BAD_GATEWAY_BODY", message="Malformed response"),
        InternalError(code="INTERNAL_BUG", message="Unexpected state"),
    ],
)
def test_raise_temporal_for_domain_error_marks_terminal_categories_non_retryable(
    err: DomainError,
) -> None:
    with pytest.raises(ApplicationError) as exc_info:
        raise_temporal_for_domain_error(err)
    assert exc_info.value.non_retryable is True
    assert exc_info.value.type == err.code
    assert exc_info.value.next_retry_delay is None


@pytest.mark.unit
def test_raise_temporal_for_domain_error_marks_transient_error_retryable() -> None:
    err = TransientError(code="HES_TIMEOUT", message="Upstream read timeout")
    with pytest.raises(ApplicationError) as exc_info:
        raise_temporal_for_domain_error(err)
    assert exc_info.value.non_retryable is False
    assert exc_info.value.type == "HES_TIMEOUT"
    assert exc_info.value.next_retry_delay is None


@pytest.mark.unit
def test_raise_temporal_for_domain_error_propagates_rate_limit_delay() -> None:
    err = RateLimitedError(
        code="HTTP_429",
        message="Quota exhausted",
        retry_after_seconds=42.5,
    )
    with pytest.raises(ApplicationError) as exc_info:
        raise_temporal_for_domain_error(err)
    assert exc_info.value.non_retryable is False
    assert exc_info.value.type == "HTTP_429"
    assert exc_info.value.next_retry_delay == timedelta(seconds=42.5)


@pytest.mark.unit
def test_raise_temporal_for_domain_error_clamps_excessive_rate_limit_delay() -> None:
    err = RateLimitedError(
        code="HTTP_429",
        message="Quota exhausted",
        retry_after_seconds=99_999.0,
    )
    with pytest.raises(ApplicationError) as exc_info:
        raise_temporal_for_domain_error(err, max_delay_seconds=300.0)
    assert exc_info.value.non_retryable is False
    assert exc_info.value.next_retry_delay == timedelta(seconds=300.0)


@pytest.mark.unit
def test_raise_temporal_for_domain_error_scrubs_remediation_hint() -> None:
    err = ValidationError(
        code="BAD_TOKEN",
        message="Rejected",
        remediation_hint="Rotate Bearer supersecretvalue123456 immediately",
    )
    with pytest.raises(ApplicationError) as exc_info:
        raise_temporal_for_domain_error(err)
    assert exc_info.value.non_retryable is True
    assert "supersecretvalue123456" not in str(exc_info.value)
    assert "[Remediation:" in str(exc_info.value)


@pytest.mark.unit
def test_raise_temporal_for_domain_error_ignores_whitespace_only_hint() -> None:
    err = ValidationError(code="BAD_FIELD", message="Invalid value", remediation_hint="   ")
    with pytest.raises(ApplicationError) as exc_info:
        raise_temporal_for_domain_error(err)
    assert "[Remediation:" not in str(exc_info.value)


@pytest.mark.unit
def test_raise_temporal_for_domain_error_handles_rate_limited_protocol_without_delay() -> None:
    class _RateLimitedProtocolError:
        code = "PROTOCOL_RATE_LIMIT"
        message = "Back off"
        category = ErrorCategory.RATE_LIMITED
        remediation_hint = ""
        retryable = True
        retry_after_seconds = None
        details: ClassVar[MappingProxyType[str, str]] = MappingProxyType({})

    with pytest.raises(ApplicationError) as exc_info:
        raise_temporal_for_domain_error(_RateLimitedProtocolError())
    assert exc_info.value.non_retryable is False
    assert exc_info.value.type == "PROTOCOL_RATE_LIMIT"
    assert exc_info.value.next_retry_delay == timedelta(seconds=1.0)


@pytest.mark.unit
def test_raise_temporal_for_domain_error_rejects_overflow_max_delay() -> None:
    err = RateLimitedError(code="HTTP_429", message="Slow down", retry_after_seconds=10.0)
    with pytest.raises(ValueError, match="max_delay_seconds"):
        raise_temporal_for_domain_error(err, max_delay_seconds=1e20)
