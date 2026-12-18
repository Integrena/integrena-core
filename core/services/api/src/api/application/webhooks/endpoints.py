"""Co-located CQRS commands and use cases for WebhookEndpoint administration."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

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
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    UnsetType,
    ValidationError,
)
from webhooks import VerificationStrategy, WebhookEndpoint, WebhookEndpointRepositoryPort


class ListWebhookEndpointsUseCase:
    def __init__(self, *, webhook_endpoint_repo: WebhookEndpointRepositoryPort | None) -> None:
        self._repo = webhook_endpoint_repo

    async def execute(
        self, *, bound_connection_id: str | None = None
    ) -> Result[tuple[WebhookEndpoint, ...], DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        return Result.ok(await self._repo.list_endpoints(bound_connection_id=bound_connection_id))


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
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = webhook_endpoint_repo
        self._ops = ops_store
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
            return Result.fail(audit_res.unwrap_err())
        saved_res = await self._repo.save_endpoint(candidate)
        if saved_res.is_err:
            return Result.fail(saved_res.unwrap_err())
        return Result.ok(saved_res.unwrap())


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
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = webhook_endpoint_repo
        self._ops = ops_store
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
        saved_res = await self._repo.save_endpoint(updated_ep)
        if saved_res.is_err:
            return Result.fail(saved_res.unwrap_err())
        return Result.ok(saved_res.unwrap())


@dataclass(frozen=True)
class RotateWebhookSecretCommand:
    endpoint_id: str
    new_primary_secret_ref: str
    reason: str


class RotateWebhookSecretUseCase:
    def __init__(
        self,
        *,
        webhook_endpoint_repo: WebhookEndpointRepositoryPort | None,
        ops_store: PlatformOpsStorePort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = webhook_endpoint_repo
        self._ops = ops_store
        self._clock = clock

    async def execute(
        self, cmd: RotateWebhookSecretCommand, *, operator: AuthenticatedOperator
    ) -> Result[WebhookEndpoint, DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        clean_reason = cmd.reason.strip()
        if not clean_reason:
            return Result.fail(
                ValidationError(
                    code="INVALID_ROTATION_REASON",
                    message="A non-empty audit reason is required to rotate webhook secrets.",
                    remediation_hint="Provide an explanation or ticket reference in 'reason'.",
                )
            )
        existing = await self._repo.get_by_id(cmd.endpoint_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ENDPOINT_NOT_FOUND",
                    message=f"Webhook endpoint '{cmd.endpoint_id}' was not found.",
                    remediation_hint="Verify the webhook endpoint ID.",
                )
            )
        rot_res = existing.rotate_secret(cmd.new_primary_secret_ref, now_utc=now)
        if rot_res.is_err:
            return Result.fail(rot_res.unwrap_err())
        rotated_ep = rot_res.unwrap()
        audit_res = await append_webhook_audit(
            self._ops,
            operator=operator,
            action=PlatformAuditAction.WEBHOOK_SECRET_ROTATE,
            resource_type="webhook_endpoint",
            resource_id=rotated_ep.id,
            reason=clean_reason,
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        saved_res = await self._repo.save_endpoint(rotated_ep)
        if saved_res.is_err:
            return Result.fail(saved_res.unwrap_err())
        return Result.ok(saved_res.unwrap())


class DeleteWebhookEndpointUseCase:
    def __init__(
        self,
        *,
        webhook_endpoint_repo: WebhookEndpointRepositoryPort | None,
        ops_store: PlatformOpsStorePort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = webhook_endpoint_repo
        self._ops = ops_store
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
        del_res = await self._repo.delete_endpoint(existing.id)
        if del_res.is_err:
            return Result.fail(del_res.unwrap_err())
        if not del_res.unwrap():
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ENDPOINT_NOT_FOUND",
                    message=f"Webhook endpoint '{endpoint_id}' was not found.",
                    remediation_hint="Verify the webhook endpoint ID.",
                )
            )
        return Result.ok(None)
