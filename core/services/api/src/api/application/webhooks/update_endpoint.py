"""Co-located command & use case updating WebhookEndpoint metadata and active directory status."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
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
from seedwork import (
    UNSET,
    AuthorizationError,
    DomainError,
    NotFoundError,
    Result,
    UnsetType,
)
from webhooks import (
    VerificationStrategy,
    WebhookEndpoint,
    WebhookEndpointRepositoryPort,
    WebhookIngressDirectoryPort,
)

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class UpdateWebhookEndpointCommand:
    endpoint_id: str
    name: str | None = None
    description: str | None = None
    verification_strategy: VerificationStrategy | None = None
    primary_secret_ref: str | UnsetType | None = UNSET
    allowed_mtls_subject: str | UnsetType | None = UNSET
    bound_connection_id: str | UnsetType | None = UNSET
    is_active: bool | None = None


class UpdateWebhookEndpointUseCase:
    def __init__(
        self,
        *,
        webhook_endpoint_repo: WebhookEndpointRepositoryPort | None,
        ops_store: PlatformOpsStorePort | None = None,
        webhook_directory: WebhookIngressDirectoryPort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = webhook_endpoint_repo
        self._ops = ops_store
        self._directory = webhook_directory
        self._clock = clock

    async def execute(
        self, cmd: UpdateWebhookEndpointCommand, *, operator: AuthenticatedOperator
    ) -> Result[WebhookEndpoint, DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        existing = await self._repo.get_by_id(cmd.endpoint_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ENDPOINT_NOT_FOUND",
                    message=f"Webhook endpoint '{cmd.endpoint_id}' was not found.",
                    remediation_hint="Verify the webhook endpoint ID.",
                )
            )
        upd_res = existing.with_updates(
            name=cmd.name,
            description=cmd.description,
            verification_strategy=cmd.verification_strategy,
            primary_secret_ref=cmd.primary_secret_ref,
            allowed_mtls_subject=cmd.allowed_mtls_subject,
            bound_connection_id=cmd.bound_connection_id,
            is_active=cmd.is_active,
            now_utc=now,
        )
        if upd_res.is_err:
            return Result.fail(upd_res.unwrap_err())
        updated_ep = upd_res.unwrap()

        tenant_id: str | None = None
        synced_active = False
        if self._directory is not None and cmd.is_active is not None:
            if operator.tenant_id is None or not operator.tenant_id.strip():
                return Result.fail(
                    AuthorizationError(
                        code="TENANT_CONTEXT_MISSING",
                        message="Authenticated tenant_id is required to update webhook status.",
                        remediation_hint="Authenticate with a tenant-scoped token.",
                    )
                )
            tenant_id = operator.tenant_id.strip()

        audit_res = await append_webhook_audit(
            self._ops,
            operator=operator,
            action=PlatformAuditAction.WEBHOOK_ENDPOINT_UPDATE,
            resource_type="webhook_endpoint",
            resource_id=updated_ep.id,
            reason=f"Updated webhook ingress endpoint '{updated_ep.endpoint_slug}'",
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        if self._directory is not None and cmd.is_active is not None and tenant_id is not None:
            sync_res = await self._directory.set_slug_active(
                endpoint_slug=updated_ep.endpoint_slug,
                tenant_id=tenant_id,
                is_active=updated_ep.is_active,
            )
            if sync_res.is_err:
                return Result.fail(sync_res.unwrap_err())
            synced_active = True

        saved_res = await self._repo.save_endpoint(updated_ep)
        if saved_res.is_err:
            if synced_active and self._directory is not None and tenant_id is not None:
                comp_res = await self._directory.set_slug_active(
                    endpoint_slug=existing.endpoint_slug,
                    tenant_id=tenant_id,
                    is_active=existing.is_active,
                )
                if comp_res.is_err:
                    logger.error(
                        "webhook_slug_status_compensation_failed",
                        endpoint_slug=existing.endpoint_slug,
                        tenant_id=tenant_id,
                        error=comp_res.unwrap_err().code,
                    )
            return Result.fail(saved_res.unwrap_err())
        return Result.ok(saved_res.unwrap())
