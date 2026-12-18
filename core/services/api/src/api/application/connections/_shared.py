"""Shared runtime helpers for Self-Service Connections CQRS use cases."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime

import structlog

from api.ports import (
    AuthenticatedOperator,
    ConnectionHealthDto,
    ConnectionSyncOrchestratorPort,
    PlatformOpsStorePort,
)
from audit import PlatformAuditAction
from connections import (
    ConnectionSpec,
    PlatformConnectionCategory,
    ResolvedConnectionAuth,
)
from http_api import append_operator_audit, require_aware_now, utc_now
from http_client import HttpAuthExpiredError, OAuth2TokenManagerPort
from security import scrub_string_value
from seedwork import (
    DomainError,
    InternalError,
    NotFoundError,
    RateLimitedError,
    Result,
    TransientError,
    UpstreamFailureError,
)

logger = structlog.get_logger(__name__)

DEFAULT_ALLOWED_CONNECTION_CATEGORIES: frozenset[str] = frozenset(
    category.value for category in PlatformConnectionCategory
)


def store_unavailable() -> DomainError:
    """Return canonical error when ConnectionRepositoryPort is unavailable on ApiRuntime."""
    return TransientError(
        code="CONNECTIONS_STORE_UNAVAILABLE",
        message="Connections persistence store is not configured on this API runtime.",
        remediation_hint="Wire ConnectionRepositoryPort on ApiRuntime before serving requests.",
    )


def schedule_id_for(connection_id: str, entity_id: str) -> str:
    return f"sync-sched-{connection_id}-{entity_id}"


def match_health(
    conn: ConnectionSpec,
    health_items: tuple[ConnectionHealthDto, ...],
) -> ConnectionHealthDto | None:
    for item in health_items:
        if item.connection_id == conn.slug or item.connection_id == conn.id:
            return item
    for item in health_items:
        if item.vendor.lower() == conn.vendor.lower() and item.endpoint_url.rstrip(
            "/"
        ) == conn.endpoint_url.rstrip("/"):
            return item
    return None


async def append_connection_audit(
    ops_store: PlatformOpsStorePort | None,
    *,
    operator: AuthenticatedOperator,
    action: PlatformAuditAction,
    resource_type: str,
    resource_id: str,
    reason: str,
    metadata: Mapping[str, str] | None = None,
    now: datetime,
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
        failure_event="connection_audit_append_failed",
        unavailable_message="Audit log store is unavailable; refusing unaudited connection mutation.",
    )


async def delete_sync_schedule_idempotent(
    orchestrator: ConnectionSyncOrchestratorPort | None,
    *,
    connection_id: str,
    entity_id: str,
    schedule_id: str,
    failure_event: str,
) -> Result[None, DomainError]:
    """Delete a Temporal Sync Schedule, treating NotFoundError as an idempotent success."""
    if orchestrator is None:
        return Result.ok(None)
    sched_res = await orchestrator.delete_sync_schedule(schedule_id=schedule_id)
    if sched_res.is_err:
        sched_err = sched_res.unwrap_err()
        logger.error(
            failure_event,
            connection_id=connection_id,
            entity_id=entity_id,
            schedule_id=schedule_id,
            error_code=sched_err.code,
            error_message=scrub_string_value(sched_err.message),
        )
        if not isinstance(sched_err, NotFoundError):
            return Result.fail(sched_err)
    return Result.ok(None)


def translate_outbound_error(err: DomainError) -> DomainError:
    """Isolate upstream connector/IdP/secret failures from Integrena API client status codes.

    Prevents upstream 401/403/404/413/422 responses from leaking as Integrena API 401
    (which would forcibly log out dashboard operators) or blaming operator requests.
    """
    if isinstance(err, (InternalError, TransientError, RateLimitedError, UpstreamFailureError)):
        return err
    return UpstreamFailureError(
        code=err.code,
        message=err.message,
        remediation_hint=err.remediation_hint,
    )


async def run_with_oauth2_retry[T](
    *,
    resolved_auth: ResolvedConnectionAuth,
    oauth2_tokens: OAuth2TokenManagerPort | None,
    operation: Callable[[Mapping[str, str] | None], Awaitable[Result[T, DomainError]]],
) -> Result[T, DomainError]:
    """Execute a discovery/probe HTTP call with single-flight OAuth2 token refresh on expiry."""
    headers = resolved_auth.headers or None
    res = await operation(headers)
    if (
        res.is_err
        and isinstance(res.unwrap_err(), HttpAuthExpiredError)
        and resolved_auth.oauth2_config is not None
        and oauth2_tokens is not None
        and resolved_auth.access_token is not None
    ):
        rot_res = await oauth2_tokens.refresh_if_unchanged(
            resolved_auth.oauth2_config,
            stale_access_token=resolved_auth.access_token,
        )
        if rot_res.is_ok:
            rotated = rot_res.unwrap()
            refreshed_headers = {
                **(headers or {}),
                "Authorization": f"{rotated.token_type} {rotated.access_token}",
            }
            return await operation(refreshed_headers)
        return Result.fail(rot_res.unwrap_err())
    return res


__all__ = [
    "DEFAULT_ALLOWED_CONNECTION_CATEGORIES",
    "append_connection_audit",
    "delete_sync_schedule_idempotent",
    "match_health",
    "require_aware_now",
    "run_with_oauth2_retry",
    "schedule_id_for",
    "store_unavailable",
    "translate_outbound_error",
    "utc_now",
]
