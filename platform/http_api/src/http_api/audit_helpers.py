"""Shared UTC clock, audit validation, and fail-closed operator audit helpers for API & plugins."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from datetime import UTC, datetime

import structlog

from audit import OperatorAuditEntry, PlatformAuditAction
from http_api.ports import AuthenticatedOperator, PlatformOpsStorePort
from security import scrub_string_value
from seedwork import (
    DomainError,
    Result,
    TransientError,
    ValidationError,
    normalize_optional_utc,
)

logger = structlog.get_logger(__name__)

MIN_OPERATOR_REASON_LENGTH = 5
MAX_OPERATOR_REASON_LENGTH = 500
MAX_AUDIT_RESOURCE_ID_LENGTH = 128
_SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_\-]{1,128}$")


def utc_now() -> datetime:
    """Return current timezone-aware UTC timestamp."""
    return datetime.now(UTC)


def require_aware_now(clock: Callable[[], datetime]) -> Result[datetime, DomainError]:
    """Validate that a clock callback returned a timezone-aware UTC timestamp."""
    return normalize_optional_utc(clock(), field_name="clock")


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


async def append_operator_audit(
    ops_store: PlatformOpsStorePort | None,
    *,
    operator: AuthenticatedOperator,
    action: PlatformAuditAction | str,
    resource_type: str,
    resource_id: str,
    reason: str,
    now: datetime,
    metadata: Mapping[str, str] | None = None,
    failure_event: str = "operator_audit_append_failed",
    unavailable_message: str = "Audit log store is unavailable; refusing unaudited operation.",
) -> Result[None, DomainError]:
    """Append an immutable NERC CIP operator audit entry, failing closed on any persistence error."""
    if ops_store is None:
        return Result.fail(
            TransientError(
                code="AUDIT_STORE_UNAVAILABLE",
                message=unavailable_message,
                remediation_hint=(
                    "Wire PlatformOpsStorePort on app.state.api_host before executing audited actions."
                ),
            )
        )
    action_value = action.value if isinstance(action, PlatformAuditAction) else action
    entry = OperatorAuditEntry.create(
        actor_subject=operator.subject,
        action=action_value,
        resource_type=resource_type,
        resource_id=resource_id,
        reason=reason,
        metadata={**operator.audit_context_metadata(), **(metadata or {})},
        created_at_utc=now,
    )
    audit_res = await ops_store.append_audit_log(entry)
    if audit_res.is_err:
        audit_err = audit_res.unwrap_err()
        logger.error(
            failure_event,
            action=action_value,
            resource_type=resource_type,
            resource_id=resource_id,
            error_code=audit_err.code,
            error_message=scrub_string_value(audit_err.message),
        )
        return Result.fail(audit_err)
    return Result.ok(None)
