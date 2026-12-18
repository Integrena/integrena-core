"""FastAPI routes for Control Plane app subscriptions and tenant entitlements."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, Field

from control_plane.api.deps import (
    enforce_platform_scope,
    enforce_tenant_idor,
    require_control_plane_runtime,
)
from control_plane.application import (
    QueryEntitlementsUseCase,
    SubscribeAppCommand,
    SubscribeAppUseCase,
    UnsubscribeAppCommand,
    UnsubscribeAppUseCase,
)
from control_plane.domain import ControlPlaneCapability, PlanTier, SubscriptionStatus
from http_api import AuthenticatedOperator, RequireCapability, raise_http_for_domain_error

router = APIRouter(
    prefix="/api/v1/control/tenants/{tenant_id}",
    tags=["control-plane-subscriptions"],
)

_SubWriteOp = Annotated[
    AuthenticatedOperator,
    Depends(
        RequireCapability(
            ControlPlaneCapability.SUBSCRIPTIONS_WRITE.value,
            resource_type="control_subscription",
            resource_id_param="tenant_id",
        )
    ),
]
_SubReadOp = Annotated[
    AuthenticatedOperator,
    Depends(
        RequireCapability(
            ControlPlaneCapability.TENANTS_READ.value,
            resource_type="control_subscription",
            resource_id_param="tenant_id",
        )
    ),
]


class SubscribeAppRequest(BaseModel):
    app_slug: str = Field(min_length=1, max_length=64)
    plan_tier: PlanTier
    dedicated_shard_id: str | None = None


class SubscriptionResponse(BaseModel):
    id: str
    tenant_id: str
    app_slug: str
    plan_tier: PlanTier
    shard_id: str
    status: SubscriptionStatus


class EntitlementsResponse(BaseModel):
    tenant_id: str
    enabled_apps: list[str]


@router.post("/subscriptions", response_model=SubscriptionResponse)
async def subscribe_app(
    tenant_id: str,
    body: SubscribeAppRequest,
    request: Request,
    operator: _SubWriteOp,
) -> SubscriptionResponse:
    if body.plan_tier is PlanTier.ENTERPRISE or body.dedicated_shard_id is not None:
        await enforce_platform_scope(request, operator)
    await enforce_tenant_idor(request, operator, tenant_id)
    rt = require_control_plane_runtime(request)
    res = await SubscribeAppUseCase(
        apps=rt.apps,
        tenants=rt.tenants,
        subscriptions=rt.subscriptions,
        shard_placement=rt.shard_placement,
        clock=rt.clock,
    ).execute(
        SubscribeAppCommand(
            tenant_id=tenant_id,
            app_slug=body.app_slug,
            plan_tier=body.plan_tier,
            dedicated_shard_id=body.dedicated_shard_id,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    sub = res.unwrap()
    return SubscriptionResponse(
        id=sub.id,
        tenant_id=sub.tenant_id,
        app_slug=sub.app_slug,
        plan_tier=sub.plan_tier,
        shard_id=sub.shard_id,
        status=sub.status,
    )


@router.delete("/subscriptions/{app_slug}", response_model=SubscriptionResponse)
async def unsubscribe_app(
    tenant_id: str,
    app_slug: str,
    request: Request,
    operator: _SubWriteOp,
) -> SubscriptionResponse:
    await enforce_tenant_idor(request, operator, tenant_id)
    rt = require_control_plane_runtime(request)
    res = await UnsubscribeAppUseCase(
        subscriptions=rt.subscriptions,
        shard_placement=rt.shard_placement,
        tenants=rt.tenants,
        clock=rt.clock,
    ).execute(UnsubscribeAppCommand(tenant_id=tenant_id, app_slug=app_slug))
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    sub = res.unwrap()
    return SubscriptionResponse(
        id=sub.id,
        tenant_id=sub.tenant_id,
        app_slug=sub.app_slug,
        plan_tier=sub.plan_tier,
        shard_id=sub.shard_id,
        status=sub.status,
    )


@router.get("/entitlements", response_model=EntitlementsResponse)
async def list_entitlements(
    tenant_id: str,
    request: Request,
    operator: _SubReadOp,
) -> EntitlementsResponse:
    await enforce_tenant_idor(request, operator, tenant_id)
    rt = require_control_plane_runtime(request)
    enabled = await QueryEntitlementsUseCase(subscriptions=rt.subscriptions).get_enabled_app_slugs(
        tenant_id
    )
    return EntitlementsResponse(tenant_id=tenant_id, enabled_apps=sorted(enabled))


__all__ = ["router"]
