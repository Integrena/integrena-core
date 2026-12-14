"""Pure UTC timestamp normalization helpers for canonical domain models."""

from __future__ import annotations

from datetime import UTC, datetime

from seedwork import DomainError, Result, ValidationError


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
                remediation_hint="Attach explicit UTC timezone info on canonical timestamps.",
            )
        )
    return Result.ok(ts.astimezone(UTC))
