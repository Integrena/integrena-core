"""Unified Inbound Webhook Ingress (/api/v1/ingress/{endpoint_slug}) & Endpoint Admin Router."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request, Response
from pydantic import BaseModel, Field

from api.application.webhooks import (
    UNSET,
    CreateWebhookEndpointCommand,
    CreateWebhookEndpointUseCase,
    CreateWebhookEventRouteCommand,
    CreateWebhookEventRouteUseCase,
    DeleteWebhookEndpointUseCase,
    DeleteWebhookEventRouteCommand,
    DeleteWebhookEventRouteUseCase,
    ListWebhookEndpointsUseCase,
    ReceiveIngressWebhookCommand,
    ReceiveIngressWebhookUseCase,
    RotateWebhookSecretCommand,
    RotateWebhookSecretUseCase,
    UpdateWebhookEndpointCommand,
    UpdateWebhookEndpointUseCase,
)
from api.auth import RequireCapability, get_api_runtime
from api.ports import AuthenticatedOperator, resolve_plugin_bundle
from api.routers.errors import raise_http_for_domain_error
from authz import PlatformCapability
from seedwork import PayloadTooLargeError
from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
)

router = APIRouter(prefix="/api/v1", tags=["ingress"])

MAX_WEBHOOK_BODY_BYTES = 2 * 1024 * 1024  # 2 MiB hard HTTP ingestion ceiling


class IngressAcceptedResponse(BaseModel):
    raw_event_id: str
    correlation_id: str
    endpoint_slug: str
    event_name: str | None = None
    payload_semantic: str
    dispatch_mode: str
    target_ref: str
    sync_run_id: str | None = None
    workflow_id: str | None = None
    records_accepted: int = 0
    late_callback_recorded: bool = False


class WebhookEventRouteResponse(BaseModel):
    id: str
    endpoint_id: str
    event_pattern: str
    payload_semantic: str
    dispatch_mode: str
    target_ref: str
    correlation_key_path: str | None = None
    priority: int
    is_active: bool
    created_at_utc: datetime


class WebhookEndpointResponse(BaseModel):
    id: str
    endpoint_slug: str
    ingress_path: str
    name: str
    description: str
    verification_strategy: str
    primary_secret_ref: str | None = None
    secondary_secret_ref: str | None = None
    allowed_mtls_subject: str | None = None
    secret_rotated_at_utc: datetime | None = None
    bound_connection_id: str | None = None
    is_active: bool
    event_routes: list[WebhookEventRouteResponse] = Field(default_factory=list)
    created_at_utc: datetime
    updated_at_utc: datetime


class WebhookEndpointListResponse(BaseModel):
    items: list[WebhookEndpointResponse]


class CreateWebhookEndpointRequest(BaseModel):
    endpoint_slug: str = Field(..., min_length=2, max_length=63)
    name: str = Field(..., min_length=1, max_length=128)
    verification_strategy: VerificationStrategy = VerificationStrategy.HMAC_SHA256
    primary_secret_ref: str | None = Field(default=None, max_length=256)
    allowed_mtls_subject: str | None = Field(default=None, max_length=512)
    description: str = Field(default="", max_length=2000)
    bound_connection_id: str | None = Field(default=None, max_length=64)


class UpdateWebhookEndpointRequest(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=128)
    description: str | None = Field(default=None, max_length=2000)
    verification_strategy: VerificationStrategy | None = None
    primary_secret_ref: str | None = Field(default=None, max_length=256)
    allowed_mtls_subject: str | None = Field(default=None, max_length=512)
    bound_connection_id: str | None = Field(default=None, max_length=64)
    is_active: bool | None = None


class RotateWebhookSecretRequest(BaseModel):
    new_primary_secret_ref: str = Field(..., min_length=1, max_length=256)
    reason: str = Field(..., min_length=1, max_length=500)


class CreateWebhookEventRouteRequest(BaseModel):
    event_pattern: str = Field(..., min_length=1, max_length=128)
    payload_semantic: PayloadSemantic
    dispatch_mode: WebhookDispatchMode
    target_ref: str = Field(..., min_length=1, max_length=256)
    correlation_key_path: str | None = Field(default=None, max_length=128)
    priority: int = Field(default=100, ge=0, le=10_000)
    is_active: bool = True


def _route_to_response(route: WebhookEventRoute) -> WebhookEventRouteResponse:
    return WebhookEventRouteResponse(
        id=route.id,
        endpoint_id=route.endpoint_id,
        event_pattern=route.event_pattern,
        payload_semantic=route.payload_semantic.value,
        dispatch_mode=route.dispatch_mode.value,
        target_ref=route.target_ref,
        correlation_key_path=route.correlation_key_path,
        priority=route.priority,
        is_active=route.is_active,
        created_at_utc=route.created_at_utc,
    )


def _endpoint_to_response(ep: WebhookEndpoint) -> WebhookEndpointResponse:
    return WebhookEndpointResponse(
        id=ep.id,
        endpoint_slug=ep.endpoint_slug,
        ingress_path=ep.ingress_path,
        name=ep.name,
        description=ep.description,
        verification_strategy=ep.verification_strategy.value,
        primary_secret_ref=ep.primary_secret_ref,
        secondary_secret_ref=ep.secondary_secret_ref,
        allowed_mtls_subject=ep.allowed_mtls_subject,
        secret_rotated_at_utc=ep.secret_rotated_at_utc,
        bound_connection_id=ep.bound_connection_id,
        is_active=ep.is_active,
        event_routes=[_route_to_response(r) for r in ep.event_routes],
        created_at_utc=ep.created_at_utc,
        updated_at_utc=ep.updated_at_utc,
    )


async def _read_bounded_body(request: Request, *, max_bytes: int) -> bytes:
    """Stream request body with an early 413 cutoff so oversized payloads never exhaust RAM."""
    chunks: list[bytes] = []
    total = 0
    async for chunk in request.stream():
        total += len(chunk)
        if total > max_bytes:
            raise_http_for_domain_error(
                PayloadTooLargeError(
                    code="PAYLOAD_TOO_LARGE",
                    message=f"Webhook body exceeds maximum allowed size of {max_bytes} bytes.",
                    remediation_hint="Batch webhook deliveries under 2 MiB per HTTP request.",
                )
            )
        chunks.append(chunk)
    return b"".join(chunks)


@router.post(
    "/ingress/{endpoint_slug}",
    response_model=IngressAcceptedResponse,
    status_code=202,
)
async def receive_ingress_webhook(
    request: Request,
    endpoint_slug: str,
) -> IngressAcceptedResponse:
    """Universal clean domain-agnostic ingress URL multiplexing DATA sync & COMMAND workflows."""
    runtime = get_api_runtime(request)
    bundle = resolve_plugin_bundle(runtime)
    raw_body = await _read_bounded_body(request, max_bytes=MAX_WEBHOOK_BODY_BYTES)
    res = await ReceiveIngressWebhookUseCase(
        webhook_endpoint_repo=runtime.webhook_endpoint_repo,
        raw_event_repo=runtime.raw_event_repo,
        connection_repo=runtime.connection_repo,
        sync_run_repo=runtime.sync_run_repo,
        sync_orchestrator=runtime.sync_orchestrator,
        ingress_dispatcher=runtime.ingress_dispatcher,
        device_command_repo=runtime.device_command_repo,
        object_storage=runtime.object_storage,
        secret_provider=runtime.secret_provider,
        trusted_proxy_cidrs=runtime.trusted_proxy_cidrs,
        allowed_command_workflows=bundle.webhook_command_workflows,
    ).execute(
        ReceiveIngressWebhookCommand(
            endpoint_slug=endpoint_slug,
            raw_body=raw_body,
            headers=dict(request.headers.items()),
            query_params=dict(request.query_params.items()),
            peer_ip=request.client.host if request.client is not None else None,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    return IngressAcceptedResponse(
        raw_event_id=dto.raw_event_id,
        correlation_id=dto.correlation_id,
        endpoint_slug=dto.endpoint_slug,
        event_name=dto.event_name,
        payload_semantic=dto.payload_semantic.value,
        dispatch_mode=dto.dispatch_mode.value,
        target_ref=dto.target_ref,
        sync_run_id=dto.sync_run_id,
        workflow_id=dto.workflow_id,
        records_accepted=dto.records_accepted,
        late_callback_recorded=dto.late_callback_recorded,
    )


@router.get("/webhook-endpoints", response_model=WebhookEndpointListResponse)
async def list_webhook_endpoints(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="webhook_endpoint")),
    ],
    bound_connection_id: Annotated[str | None, Query()] = None,
) -> WebhookEndpointListResponse:
    runtime = get_api_runtime(request)
    res = await ListWebhookEndpointsUseCase(
        webhook_endpoint_repo=runtime.webhook_endpoint_repo,
    ).execute(bound_connection_id=bound_connection_id)
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return WebhookEndpointListResponse(items=[_endpoint_to_response(ep) for ep in res.unwrap()])


@router.post("/webhook-endpoints", response_model=WebhookEndpointResponse, status_code=201)
async def create_webhook_endpoint(
    request: Request,
    body: CreateWebhookEndpointRequest,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(PlatformCapability.OPS_OPERATOR, resource_type="webhook_endpoint")
        ),
    ],
) -> WebhookEndpointResponse:
    runtime = get_api_runtime(request)
    res = await CreateWebhookEndpointUseCase(
        webhook_endpoint_repo=runtime.webhook_endpoint_repo,
        ops_store=runtime.ops_store,
    ).execute(
        CreateWebhookEndpointCommand(
            endpoint_slug=body.endpoint_slug,
            name=body.name,
            verification_strategy=body.verification_strategy,
            primary_secret_ref=body.primary_secret_ref,
            allowed_mtls_subject=body.allowed_mtls_subject,
            description=body.description,
            bound_connection_id=body.bound_connection_id,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _endpoint_to_response(res.unwrap())


@router.put("/webhook-endpoints/{endpoint_id}", response_model=WebhookEndpointResponse)
async def update_webhook_endpoint(
    request: Request,
    endpoint_id: str,
    body: UpdateWebhookEndpointRequest,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="webhook_endpoint",
                resource_id_param="endpoint_id",
            )
        ),
    ],
) -> WebhookEndpointResponse:
    runtime = get_api_runtime(request)
    fields_set = body.model_fields_set
    res = await UpdateWebhookEndpointUseCase(
        webhook_endpoint_repo=runtime.webhook_endpoint_repo,
        ops_store=runtime.ops_store,
    ).execute(
        UpdateWebhookEndpointCommand(
            endpoint_id=endpoint_id,
            name=body.name,
            description=body.description,
            verification_strategy=body.verification_strategy,
            primary_secret_ref=(
                body.primary_secret_ref if "primary_secret_ref" in fields_set else UNSET
            ),
            allowed_mtls_subject=(
                body.allowed_mtls_subject if "allowed_mtls_subject" in fields_set else UNSET
            ),
            bound_connection_id=(
                body.bound_connection_id if "bound_connection_id" in fields_set else UNSET
            ),
            is_active=body.is_active,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _endpoint_to_response(res.unwrap())


@router.post(
    "/webhook-endpoints/{endpoint_id}/rotate-secret",
    response_model=WebhookEndpointResponse,
)
async def rotate_webhook_secret(
    request: Request,
    endpoint_id: str,
    body: RotateWebhookSecretRequest,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="webhook_endpoint",
                resource_id_param="endpoint_id",
            )
        ),
    ],
) -> WebhookEndpointResponse:
    runtime = get_api_runtime(request)
    res = await RotateWebhookSecretUseCase(
        webhook_endpoint_repo=runtime.webhook_endpoint_repo,
        ops_store=runtime.ops_store,
    ).execute(
        RotateWebhookSecretCommand(
            endpoint_id=endpoint_id,
            new_primary_secret_ref=body.new_primary_secret_ref,
            reason=body.reason,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _endpoint_to_response(res.unwrap())


@router.delete("/webhook-endpoints/{endpoint_id}", status_code=204)
async def delete_webhook_endpoint(
    request: Request,
    endpoint_id: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_REPLAY_ADMIN,
                resource_type="webhook_endpoint",
                resource_id_param="endpoint_id",
            )
        ),
    ],
) -> Response:
    runtime = get_api_runtime(request)
    res = await DeleteWebhookEndpointUseCase(
        webhook_endpoint_repo=runtime.webhook_endpoint_repo,
        ops_store=runtime.ops_store,
    ).execute(endpoint_id, operator=operator)
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return Response(status_code=204)


@router.post(
    "/webhook-endpoints/{endpoint_id}/routes",
    response_model=WebhookEventRouteResponse,
    status_code=201,
)
async def create_webhook_event_route(
    request: Request,
    endpoint_id: str,
    body: CreateWebhookEventRouteRequest,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="webhook_endpoint",
                resource_id_param="endpoint_id",
            )
        ),
    ],
) -> WebhookEventRouteResponse:
    runtime = get_api_runtime(request)
    bundle = resolve_plugin_bundle(runtime)
    res = await CreateWebhookEventRouteUseCase(
        webhook_endpoint_repo=runtime.webhook_endpoint_repo,
        connection_repo=runtime.connection_repo,
        ops_store=runtime.ops_store,
        allowed_command_workflows=bundle.webhook_command_workflows,
    ).execute(
        CreateWebhookEventRouteCommand(
            endpoint_id=endpoint_id,
            event_pattern=body.event_pattern,
            payload_semantic=body.payload_semantic,
            dispatch_mode=body.dispatch_mode,
            target_ref=body.target_ref,
            correlation_key_path=body.correlation_key_path,
            priority=body.priority,
            is_active=body.is_active,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _route_to_response(res.unwrap())


@router.delete("/webhook-endpoints/{endpoint_id}/routes/{route_id}", status_code=204)
async def delete_webhook_event_route(
    request: Request,
    endpoint_id: str,
    route_id: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="webhook_endpoint",
                resource_id_param="endpoint_id",
            )
        ),
    ],
) -> Response:
    runtime = get_api_runtime(request)
    res = await DeleteWebhookEventRouteUseCase(
        webhook_endpoint_repo=runtime.webhook_endpoint_repo,
        ops_store=runtime.ops_store,
    ).execute(
        DeleteWebhookEventRouteCommand(
            endpoint_id=endpoint_id,
            route_id=route_id,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return Response(status_code=204)
