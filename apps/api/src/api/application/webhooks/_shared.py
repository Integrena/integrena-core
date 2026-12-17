"""Shared helpers for Unified Webhook Ingress and Admin CQRS use cases."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from datetime import datetime

import structlog

from api.ports import AuthenticatedOperator, PlatformOpsStorePort
from audit import (
    PlatformAuditAction,
    RawEventAudit,
    RawEventAuditRepositoryPort,
    RawEventStatus,
)
from http_api import append_operator_audit, require_aware_now, utc_now
from seedwork import DomainError, JsonDict, Result, TransientError

logger = structlog.get_logger(__name__)


def store_unavailable() -> DomainError:
    """Return canonical error when WebhookEndpointRepositoryPort is not wired."""
    return TransientError(
        code="WEBHOOK_STORE_UNAVAILABLE",
        message="Webhook endpoint repository is not wired.",
        remediation_hint="Configure webhook_endpoint_repo on ApiRuntime.",
    )


def extract_dotted_value(body: JsonDict | None, path: str | None) -> str | None:
    """Resolve a dotted JSON key path (e.g. 'command_id' or 'data.account_number') to a string."""
    if not isinstance(body, dict) or not path:
        return None
    current: object = body
    for segment in path.split("."):
        if not isinstance(current, dict) or segment not in current:
            return None
        current = current[segment]
    if isinstance(current, str) and current.strip():
        return current.strip()
    if isinstance(current, (int, float)) and not isinstance(current, bool):
        return str(current)
    return None


def extract_records(decoded: object) -> list[JsonDict] | None:
    """Extract normalized JSON record dicts from an inbound DATA webhook payload."""
    if isinstance(decoded, dict):
        raw_records = decoded.get("records")
        if isinstance(raw_records, list):
            return [r for r in raw_records if isinstance(r, dict)]
        return [decoded]
    if isinstance(decoded, list):
        return [r for r in decoded if isinstance(r, dict)]
    return None


async def mark_raw_event_failed(
    raw_event_repo: RawEventAuditRepositoryPort | None,
    raw_event: RawEventAudit,
    *,
    http_status_code: int,
    reason_code: str,
    now: datetime,
) -> None:
    """Persist FAILED status and quarantine reason code on an audited raw ingress event."""
    if raw_event_repo is None:
        return
    updated = replace(
        raw_event,
        status=RawEventStatus.FAILED,
        http_status_code=http_status_code,
        quarantine_reason_code=reason_code[:64],
        processed_at_utc=now,
    )
    save_res = await raw_event_repo.save(updated)
    if save_res.is_err:
        logger.error(
            "raw_event_failure_status_update_failed",
            raw_event_id=raw_event.id,
            reason_code=reason_code,
            error_code=save_res.unwrap_err().code,
        )


async def append_webhook_audit(
    ops_store: PlatformOpsStorePort | None,
    *,
    operator: AuthenticatedOperator,
    action: PlatformAuditAction,
    resource_type: str,
    resource_id: str,
    reason: str,
    now: datetime,
    metadata: Mapping[str, str] | None = None,
) -> Result[None, DomainError]:
    return await append_operator_audit(
        ops_store,
        operator=operator,
        action=action,
        resource_type=resource_type,
        resource_id=resource_id,
        reason=reason,
        metadata=metadata,
        now=now,
        failure_event="webhook_admin_audit_failed",
        unavailable_message="Audit log store is unavailable; refusing unaudited webhook mutation.",
    )


__all__ = [
    "append_webhook_audit",
    "extract_dotted_value",
    "extract_records",
    "mark_raw_event_failed",
    "require_aware_now",
    "store_unavailable",
    "utc_now",
]
