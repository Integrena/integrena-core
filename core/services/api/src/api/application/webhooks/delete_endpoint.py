"""Co-located use case deleting a WebhookEndpoint and releasing its global slug directory entry."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

import structlog

from api.application.webhooks._shared import (
    append_webhook_audit,
    require_aware_now,
    store_unavailable,
    utc_now,
)
from api.ports import AuthenticatedOperator, PlatformOpsStorePort
from audit import PlatformAuditAction
from seedwork import AuthorizationError, DomainError, NotFoundError, Result
from webhooks import WebhookEndpointRepositoryPort, WebhookIngressDirectoryPort

logger = structlog.get_logger(__name__)


class DeleteWebhookEndpointUseCase:
    def __init__(
        self,
        *,
        webhook_endpoint_repo: WebhookEndpointRepositoryPort | None,
        ops_store: PlatformOpsStorePort | None = None,
        webhook_directory: WebhookIngressDirectoryPort | None = None,
        mt_app_slug: str = "platform",
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = webhook_endpoint_repo
        self._ops = ops_store
        self._directory = webhook_directory
        self._mt_app_slug = mt_app_slug
        self._clock = clock

    async def execute(
        self, endpoint_id: str, *, operator: AuthenticatedOperator
    ) -> Result[None, DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        existing = await self._repo.get_by_id(endpoint_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ENDPOINT_NOT_FOUND",
                    message=f"Webhook endpoint '{endpoint_id}' was not found.",
                    remediation_hint="Verify the webhook endpoint ID.",
                )
            )
        tenant_id: str | None = None
        if self._directory is not None:
            if operator.tenant_id is None or not operator.tenant_id.strip():
                return Result.fail(
                    AuthorizationError(
                        code="TENANT_CONTEXT_MISSING",
                        message="Authenticated tenant_id is required to release webhook slug.",
                        remediation_hint="Authenticate with a tenant-scoped token.",
                    )
                )
            tenant_id = operator.tenant_id.strip()

        audit_res = await append_webhook_audit(
            self._ops,
            operator=operator,
            action=PlatformAuditAction.WEBHOOK_ENDPOINT_DELETE,
            resource_type="webhook_endpoint",
            resource_id=existing.id,
            reason=f"Deleted webhook ingress endpoint '{existing.endpoint_slug}'",
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        released = False
        if self._directory is not None and tenant_id is not None:
            rel_res = await self._directory.release_slug(
                endpoint_slug=existing.endpoint_slug,
                tenant_id=tenant_id,
            )
            if rel_res.is_err:
                return Result.fail(rel_res.unwrap_err())
            released = True

        del_res = await self._repo.delete_endpoint(existing.id)
        if del_res.is_err or not del_res.unwrap():
            if released and self._directory is not None and tenant_id is not None:
                comp_res = await self._directory.reserve_slug(
                    endpoint_slug=existing.endpoint_slug,
                    tenant_id=tenant_id,
                    app_slug=operator.app_slug or self._mt_app_slug,
                    is_active=existing.is_active,
                )
                if comp_res.is_err:
                    logger.error(
                        "webhook_slug_re_reserve_compensation_failed",
                        endpoint_slug=existing.endpoint_slug,
                        tenant_id=tenant_id,
                        error=comp_res.unwrap_err().code,
                    )
            if del_res.is_err:
                return Result.fail(del_res.unwrap_err())
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ENDPOINT_NOT_FOUND",
                    message=f"Webhook endpoint '{endpoint_id}' was not found.",
                    remediation_hint="Verify the webhook endpoint ID.",
                )
            )
        return Result.ok(None)
