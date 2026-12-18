"""Authenticated Webhook Endpoint & Event Route administration endpoints."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request, Response

from api.application.webhooks import (
    CreateWebhookEndpointCommand,
    CreateWebhookEndpointUseCase,
    CreateWebhookEventRouteCommand,
    CreateWebhookEventRouteUseCase,
    DeleteWebhookEndpointUseCase,
    DeleteWebhookEventRouteCommand,
    DeleteWebhookEventRouteUseCase,
    ListWebhookEndpointsUseCase,
    RotateWebhookSecretCommand,
    RotateWebhookSecretUseCase,
    UpdateWebhookEndpointCommand,
    UpdateWebhookEndpointUseCase,
)
from api.ports import AuthenticatedOperator, resolve_module_catalog
from api.routers.webhooks.schemas import (
    CreateWebhookEndpointRequest,
    CreateWebhookEventRouteRequest,
    RotateWebhookSecretRequest,
    UpdateWebhookEndpointRequest,
    WebhookEndpointListResponse,
    WebhookEndpointResponse,
    WebhookEventRouteResponse,
    endpoint_to_response,
    route_to_response,
)
from api.runtime import get_api_runtime
from authz import PlatformCapability
from http_api import RequireCapability, raise_http_for_domain_error
from seedwork import UNSET

router = APIRouter(prefix="/api/v1", tags=["ingress"])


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
    return WebhookEndpointListResponse(items=[endpoint_to_response(ep) for ep in res.unwrap()])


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
        ops_store=runtime.platform_ops_store,
        webhook_directory=runtime.webhook_directory,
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
    return endpoint_to_response(res.unwrap())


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
        ops_store=runtime.platform_ops_store,
        webhook_directory=runtime.webhook_directory,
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
    return endpoint_to_response(res.unwrap())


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
        ops_store=runtime.platform_ops_store,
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
    return endpoint_to_response(res.unwrap())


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
        ops_store=runtime.platform_ops_store,
        webhook_directory=runtime.webhook_directory,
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
    bundle = resolve_module_catalog(runtime)
    res = await CreateWebhookEventRouteUseCase(
        webhook_endpoint_repo=runtime.webhook_endpoint_repo,
        connection_repo=runtime.connection_repo,
        ops_store=runtime.platform_ops_store,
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
    return route_to_response(res.unwrap())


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
        ops_store=runtime.platform_ops_store,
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
