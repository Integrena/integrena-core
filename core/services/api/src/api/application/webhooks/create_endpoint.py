"""Co-located command & use case creating a WebhookEndpoint with global slug reservation."""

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
from seedwork import AuthorizationError, ConflictError, DomainError, Result
from webhooks import (
    VerificationStrategy,
    WebhookEndpoint,
    WebhookEndpointRepositoryPort,
    WebhookIngressDirectoryPort,
)

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class CreateWebhookEndpointCommand:
    endpoint_slug: str
    name: str
    verification_strategy: VerificationStrategy = VerificationStrategy.HMAC_SHA256
    primary_secret_ref: str | None = None
    allowed_mtls_subject: str | None = None
    description: str = ""
    bound_connection_id: str | None = None


class CreateWebhookEndpointUseCase:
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
        self, cmd: CreateWebhookEndpointCommand, *, operator: AuthenticatedOperator
    ) -> Result[WebhookEndpoint, DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        ep_res = WebhookEndpoint.create(
            endpoint_slug=cmd.endpoint_slug,
            name=cmd.name,
            verification_strategy=cmd.verification_strategy,
            primary_secret_ref=cmd.primary_secret_ref,
            allowed_mtls_subject=cmd.allowed_mtls_subject,
            description=cmd.description,
            bound_connection_id=cmd.bound_connection_id,
            now_utc=now,
        )
        if ep_res.is_err:
            return Result.fail(ep_res.unwrap_err())
        candidate = ep_res.unwrap()
        existing_slug = await self._repo.get_by_slug(candidate.endpoint_slug)
        if existing_slug is not None:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_WEBHOOK_ENDPOINT_SLUG",
                    message=f"Webhook endpoint slug '{candidate.endpoint_slug}' already exists.",
                    remediation_hint="Choose a unique endpoint_slug or update the existing endpoint.",
                )
            )
        reserved_tenant_id: str | None = None
        if self._directory is not None:
            if operator.tenant_id is None or not operator.tenant_id.strip():
                return Result.fail(
                    AuthorizationError(
                        code="TENANT_CONTEXT_MISSING",
                        message="Authenticated tenant_id is required to reserve webhook slug.",
                        remediation_hint="Authenticate with a tenant-scoped token.",
                    )
                )
            reserved_tenant_id = operator.tenant_id.strip()
            reserve_res = await self._directory.reserve_slug(
                endpoint_slug=candidate.endpoint_slug,
                tenant_id=reserved_tenant_id,
                app_slug=operator.app_slug or self._mt_app_slug,
                is_active=candidate.is_active,
            )
            if reserve_res.is_err:
                return Result.fail(reserve_res.unwrap_err())
        audit_res = await append_webhook_audit(
            self._ops,
            operator=operator,
            action=PlatformAuditAction.WEBHOOK_ENDPOINT_CREATE,
            resource_type="webhook_endpoint",
            resource_id=candidate.id,
            reason=f"Created webhook ingress endpoint '{candidate.endpoint_slug}'",
            now=now,
            metadata={"endpoint_slug": candidate.endpoint_slug},
        )
        if audit_res.is_err:
            await self._release_compensation(candidate.endpoint_slug, reserved_tenant_id)
            return Result.fail(audit_res.unwrap_err())
        saved_res = await self._repo.save_endpoint(candidate)
        if saved_res.is_err:
            await self._release_compensation(candidate.endpoint_slug, reserved_tenant_id)
            return Result.fail(saved_res.unwrap_err())
        return Result.ok(saved_res.unwrap())

    async def _release_compensation(self, endpoint_slug: str, tenant_id: str | None) -> None:
        if self._directory is None or tenant_id is None:
            return
        rel_res = await self._directory.release_slug(
            endpoint_slug=endpoint_slug,
            tenant_id=tenant_id,
        )
        if rel_res.is_err:
            logger.error(
                "webhook_slug_release_compensation_failed",
                endpoint_slug=endpoint_slug,
                tenant_id=tenant_id,
                error=rel_res.unwrap_err().code,
            )
