"""Co-located CQRS commands and use cases for WebhookEventRoute administration."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from api.application.connections._shared import (
    store_unavailable as connections_store_unavailable,
)
from api.application.webhooks._shared import (
    append_webhook_audit,
    require_aware_now,
    store_unavailable,
    utc_now,
)
from api.ports import AuthenticatedOperator, PlatformOpsStorePort
from audit import PlatformAuditAction
from connections import ConnectionRepositoryPort
from seedwork import DomainError, NotFoundError, Result, ValidationError
from webhooks import (
    PayloadSemantic,
    WebhookDispatchMode,
    WebhookEndpointRepositoryPort,
    WebhookEventRoute,
)


@dataclass(frozen=True)
class CreateWebhookEventRouteCommand:
    endpoint_id: str
    event_pattern: str
    payload_semantic: PayloadSemantic
    dispatch_mode: WebhookDispatchMode
    target_ref: str
    correlation_key_path: str | None = None
    priority: int = 100
    is_active: bool = True


class CreateWebhookEventRouteUseCase:
    def __init__(
        self,
        *,
        webhook_endpoint_repo: WebhookEndpointRepositoryPort | None,
        connection_repo: ConnectionRepositoryPort | None = None,
        ops_store: PlatformOpsStorePort | None = None,
        allowed_command_workflows: frozenset[str] = frozenset(),
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = webhook_endpoint_repo
        self._connections = connection_repo
        self._ops = ops_store
        self._allowed_command_workflows = frozenset(
            wf.strip() for wf in allowed_command_workflows if wf.strip()
        )
        self._clock = clock

    async def execute(
        self, cmd: CreateWebhookEventRouteCommand, *, operator: AuthenticatedOperator
    ) -> Result[WebhookEventRoute, DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        endpoint = await self._repo.get_by_id(cmd.endpoint_id)
        if endpoint is None:
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ENDPOINT_NOT_FOUND",
                    message=f"Webhook endpoint '{cmd.endpoint_id}' was not found.",
                    remediation_hint="Provision the WebhookEndpoint before adding event routes.",
                )
            )
        if cmd.dispatch_mode is WebhookDispatchMode.START_WORKFLOW:
            if cmd.target_ref.strip() not in self._allowed_command_workflows:
                return Result.fail(
                    ValidationError(
                        code="WORKFLOW_NOT_WEBHOOK_TRIGGERABLE",
                        message=(
                            f"Workflow '{cmd.target_ref}' is not allowlisted for webhook "
                            "START_WORKFLOW dispatch."
                        ),
                        remediation_hint="Select an allowlisted business command workflow.",
                    )
                )
        elif (
            cmd.dispatch_mode is WebhookDispatchMode.SYNC_ENTITY
            and endpoint.bound_connection_id is not None
        ):
            if self._connections is None:
                return Result.fail(connections_store_unavailable())
            entity = await self._connections.get_entity_by_id(cmd.target_ref.strip())
            if entity is None or entity.connection_id != endpoint.bound_connection_id:
                return Result.fail(
                    ValidationError(
                        code="ROUTE_ENTITY_CONNECTION_MISMATCH",
                        message=(
                            "SYNC_ENTITY route target_ref must belong to the endpoint's "
                            f"bound connection '{endpoint.bound_connection_id}'."
                        ),
                        remediation_hint="Select a subscribed entity belonging to the bound connection.",
                    )
                )
        route_res = WebhookEventRoute.create(
            endpoint_id=cmd.endpoint_id,
            event_pattern=cmd.event_pattern,
            payload_semantic=cmd.payload_semantic,
            dispatch_mode=cmd.dispatch_mode,
            target_ref=cmd.target_ref,
            correlation_key_path=cmd.correlation_key_path,
            priority=cmd.priority,
            is_active=cmd.is_active,
            now_utc=now,
        )
        if route_res.is_err:
            return Result.fail(route_res.unwrap_err())
        candidate_route = route_res.unwrap()
        audit_res = await append_webhook_audit(
            self._ops,
            operator=operator,
            action=PlatformAuditAction.WEBHOOK_ROUTE_CREATE,
            resource_type="webhook_event_route",
            resource_id=candidate_route.id,
            reason=(
                f"Added {candidate_route.payload_semantic.value}/{candidate_route.dispatch_mode.value} route "
                f"'{candidate_route.event_pattern}' -> '{candidate_route.target_ref}'"
            ),
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        saved_res = await self._repo.save_route(candidate_route)
        if saved_res.is_err:
            return Result.fail(saved_res.unwrap_err())
        return Result.ok(saved_res.unwrap())


@dataclass(frozen=True)
class DeleteWebhookEventRouteCommand:
    endpoint_id: str
    route_id: str


class DeleteWebhookEventRouteUseCase:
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
        self, cmd: DeleteWebhookEventRouteCommand, *, operator: AuthenticatedOperator
    ) -> Result[None, DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        ep = await self._repo.get_by_id(cmd.endpoint_id)
        if ep is None or not any(r.id == cmd.route_id.strip() for r in ep.event_routes):
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ROUTE_NOT_FOUND",
                    message=(
                        f"Webhook event route '{cmd.route_id}' was not found on endpoint "
                        f"'{cmd.endpoint_id}'."
                    ),
                    remediation_hint="Verify both endpoint_id and route_id.",
                )
            )
        audit_res = await append_webhook_audit(
            self._ops,
            operator=operator,
            action=PlatformAuditAction.WEBHOOK_ROUTE_DELETE,
            resource_type="webhook_event_route",
            resource_id=cmd.route_id.strip(),
            reason=f"Deleted webhook event route '{cmd.route_id.strip()}' on endpoint '{ep.endpoint_slug}'",
            now=now,
            metadata={"endpoint_id": ep.id},
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        del_res = await self._repo.delete_route(
            endpoint_id=cmd.endpoint_id,
            route_id=cmd.route_id,
        )
        if del_res.is_err:
            return Result.fail(del_res.unwrap_err())
        if not del_res.unwrap():
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_ROUTE_NOT_FOUND",
                    message=f"Webhook event route '{cmd.route_id}' was not found.",
                    remediation_hint="Verify the route ID.",
                )
            )
        return Result.ok(None)
