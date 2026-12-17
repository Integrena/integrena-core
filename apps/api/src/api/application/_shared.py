"""Shared UTC clock, store-unavailable, and fail-closed operator audit helpers for API use cases."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import UTC, datetime

import structlog

from api.ports import AuthenticatedOperator, OpsStorePort
from audit import OperatorAuditEntry, PlatformAuditAction
from security import scrub_string_value
from seedwork import DomainError, Result, TransientError, normalize_optional_utc

logger = structlog.get_logger(__name__)


def utc_now() -> datetime:
    """Return current timezone-aware UTC timestamp."""
    return datetime.now(UTC)


def require_aware_now(clock: Callable[[], datetime]) -> Result[datetime, DomainError]:
    """Validate that a clock callback returned a timezone-aware UTC timestamp."""
    return normalize_optional_utc(clock(), field_name="clock")


def connections_store_unavailable() -> DomainError:
    """Return canonical error when ConnectionRepositoryPort is unavailable on ApiRuntime."""
    return TransientError(
        code="CONNECTIONS_STORE_UNAVAILABLE",
        message="Connections persistence store is not configured on this API runtime.",
        remediation_hint="Wire ConnectionRepositoryPort on ApiRuntime before serving requests.",
    )


async def append_operator_audit(
    ops_store: OpsStorePort | None,
    *,
    operator: AuthenticatedOperator,
    action: PlatformAuditAction,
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
                remediation_hint="Wire OpsStorePort on ApiRuntime before executing audited actions.",
            )
        )
    entry = OperatorAuditEntry.create(
        actor_subject=operator.subject,
        action=action,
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
            action=action.value,
            resource_type=resource_type,
            resource_id=resource_id,
            error_code=audit_err.code,
            error_message=scrub_string_value(audit_err.message),
        )
        return Result.fail(audit_err)
    return Result.ok(None)
