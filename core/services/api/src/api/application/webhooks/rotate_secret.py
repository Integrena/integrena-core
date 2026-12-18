"""Co-located command & use case rotating WebhookEndpoint verification secret."""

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
from seedwork import DomainError, NotFoundError, Result, ValidationError
from webhooks import WebhookEndpoint, WebhookEndpointRepositoryPort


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
            metadata={"endpoint_slug": rotated_ep.endpoint_slug},
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        saved_res = await self._repo.save_endpoint(rotated_ep)
        if saved_res.is_err:
            return Result.fail(saved_res.unwrap_err())
        return Result.ok(saved_res.unwrap())
