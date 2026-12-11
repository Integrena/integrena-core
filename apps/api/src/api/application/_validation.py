"""Shared operator command validation helpers for API Application Layer use cases."""

from __future__ import annotations

import re

from seedwork import DomainError, Result, ValidationError

MIN_OPERATOR_REASON_LENGTH = 5
MAX_OPERATOR_REASON_LENGTH = 500
MAX_AUDIT_RESOURCE_ID_LENGTH = 128
_SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_\-]{1,128}$")


def validate_operator_reason(raw_reason: str) -> Result[str, DomainError]:
    """Validate and trim a NERC CIP operator audit reason (5..500 non-whitespace chars)."""
    cleaned = raw_reason.strip()
    if len(cleaned) < MIN_OPERATOR_REASON_LENGTH or len(cleaned) > MAX_OPERATOR_REASON_LENGTH:
        return Result.fail(
            ValidationError(
                code="INVALID_OPERATOR_REASON",
                message=(
                    f"Operator audit reason must be between {MIN_OPERATOR_REASON_LENGTH} and "
                    f"{MAX_OPERATOR_REASON_LENGTH} non-whitespace characters."
                ),
            )
        )
    return Result.ok(cleaned)


def validate_audit_resource_id(
    raw_id: str,
    *,
    field_name: str,
    code: str,
) -> Result[str, DomainError]:
    """Validate and trim a resource identifier so it fits ``audit_log.resource_id`` (VARCHAR 128)."""
    cleaned = raw_id.strip()
    if not cleaned:
        return Result.fail(
            ValidationError(
                code=code,
                message=f"{field_name} must be non-empty.",
            )
        )
    if len(cleaned) > MAX_AUDIT_RESOURCE_ID_LENGTH:
        return Result.fail(
            ValidationError(
                code=code,
                message=f"{field_name} must not exceed {MAX_AUDIT_RESOURCE_ID_LENGTH} characters.",
            )
        )
    return Result.ok(cleaned)


def validate_optional_run_id(raw_run_id: str | None) -> Result[str | None, DomainError]:
    """Validate an optional Temporal run_id before writing any NERC CIP audit log entry."""
    if raw_run_id is None:
        return Result.ok(None)
    cleaned = raw_run_id.strip()
    if not cleaned:
        return Result.ok(None)
    if not _SAFE_RUN_ID_RE.fullmatch(cleaned):
        return Result.fail(
            ValidationError(
                code="INVALID_RUN_ID",
                message="run_id must be 1-128 alphanumeric, underscore, or hyphen characters.",
            )
        )
    return Result.ok(cleaned)
