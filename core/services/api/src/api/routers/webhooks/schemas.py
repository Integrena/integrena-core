"""Pydantic wire models and explicit DTO mappers for Webhook Ingress and Endpoint Admin routes."""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field

from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
)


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


def route_to_response(route: WebhookEventRoute) -> WebhookEventRouteResponse:
    """Map WebhookEventRoute domain model to its HTTP wire response model."""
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


def endpoint_to_response(ep: WebhookEndpoint) -> WebhookEndpointResponse:
    """Map WebhookEndpoint domain aggregate to its HTTP wire response model."""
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
        event_routes=[route_to_response(r) for r in ep.event_routes],
        created_at_utc=ep.created_at_utc,
        updated_at_utc=ep.updated_at_utc,
    )
