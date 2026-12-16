"""Pure UTC timestamp, SHA-256, and HTTP status validation helpers (zero external deps)."""

from __future__ import annotations

from datetime import UTC, datetime

from seedwork.errors import DomainError, ValidationError
from seedwork.result import Result


def is_valid_sha256(value: str) -> bool:
    """Return True when ``value`` is a 64-character lowercase hex SHA-256 digest."""
    return len(value) == 64 and all(ch in "0123456789abcdef" for ch in value)


def require_aware_utc(ts: datetime, field_name: str) -> DomainError | None:
    """Return a NAIVE_TIMESTAMP ValidationError if ``ts`` lacks timezone info."""
    if ts.tzinfo is None or ts.utcoffset() is None:
        return ValidationError(
            code="NAIVE_TIMESTAMP",
            message=f"{field_name} must be timezone-aware UTC.",
            remediation_hint="Attach explicit UTC tzinfo before constructing domain records.",
        )
    return None


def normalize_optional_utc(
    ts: datetime | None,
    *,
    field_name: str,
    default_now: datetime | None = None,
) -> Result[datetime, DomainError]:
    """Validate an optional datetime as tz-aware UTC without coercing naive host time."""
    if ts is None:
        if default_now is None:
            return Result.ok(datetime.now(UTC))
        if default_now.tzinfo is None or default_now.utcoffset() is None:
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message=f"{field_name} default timestamp must be timezone-aware UTC.",
                    remediation_hint="Attach explicit UTC timezone info on default timestamps.",
                )
            )
        return Result.ok(default_now.astimezone(UTC))
    if ts.tzinfo is None or ts.utcoffset() is None:
        return Result.fail(
            ValidationError(
                code="NAIVE_TIMESTAMP",
                message=f"{field_name} must be timezone-aware UTC.",
                remediation_hint="Attach explicit UTC timezone info on domain timestamps.",
            )
        )
    return Result.ok(ts.astimezone(UTC))


def validate_http_status_code(http_status_code: int | None) -> DomainError | None:
    """Return INVALID_HTTP_STATUS_CODE ValidationError if status code is outside 100..599."""
    if http_status_code is None:
        return None
    if isinstance(http_status_code, bool) or http_status_code < 100 or http_status_code > 599:
        return ValidationError(
            code="INVALID_HTTP_STATUS_CODE",
            message=f"http_status_code must be between 100 and 599 (got {http_status_code!r}).",
            remediation_hint="Record a valid RFC 9110 HTTP status code or leave None.",
        )
    return None
