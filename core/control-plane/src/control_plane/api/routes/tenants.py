"""FastAPI routes for Control Plane tenant lifecycle and Dedicated Cell promotion."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated
from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, Request, status
from pydantic import BaseModel, Field, field_validator

from control_plane.api.deps import (
    enforce_platform_scope,
    enforce_tenant_idor,
    require_control_plane_runtime,
    require_idempotency_key,
)
from control_plane.application import (
    DeleteTenantCommand,
    DeleteTenantUseCase,
    FinalizeDedicatedCellPromotionCommand,
    FinalizeDedicatedCellPromotionUseCase,
    PlanDedicatedCellPromotionCommand,
    PlanDedicatedCellPromotionUseCase,
    ProvisionTenantCommand,
    ProvisionTenantUseCase,
    ToggleTenantStatusCommand,
    ToggleTenantStatusUseCase,
    UpdateTenantNameCommand,
    UpdateTenantNameUseCase,
)
from control_plane.domain import (
    DEFAULT_RESOLVER_TTL_SECONDS,
    ControlPlaneCapability,
    PlanTier,
    PromotionState,
    SaaSTenant,
    TenantLifecycleStatus,
)
from http_api import AuthenticatedOperator, RequireCapability, raise_http_for_domain_error
from identity.domain import EnterpriseSsoConfig, SsoProviderKind

router = APIRouter(prefix="/api/v1/control/tenants", tags=["control-plane-tenants"])

_TenantsReadOp = Annotated[
    AuthenticatedOperator,
    Depends(
        RequireCapability(ControlPlaneCapability.TENANTS_READ.value, resource_type="control_tenant")
    ),
]
_TenantsWriteGlobalOp = Annotated[
    AuthenticatedOperator,
    Depends(
        RequireCapability(
            ControlPlaneCapability.TENANTS_WRITE.value, resource_type="control_tenant"
        )
    ),
]
_TenantsWriteScopedOp = Annotated[
    AuthenticatedOperator,
    Depends(
        RequireCapability(
            ControlPlaneCapability.TENANTS_WRITE.value,
            resource_type="control_tenant",
            resource_id_param="tenant_id",
        )
    ),
]


class SsoConfigRequest(BaseModel):
    protocol: SsoProviderKind
    issuer_url: str | None = None
    client_id: str | None = None
    client_secret: str | None = None
    metadata_url: str | None = None

    @field_validator("issuer_url", "metadata_url")
    @classmethod
    def _validate_optional_https_url(cls, v: str | None) -> str | None:
        if v is None:
            return None
        clean = v.strip()
        if not clean:
            return None
        parsed = urlsplit(clean)
        if parsed.scheme.lower() not in ("https", "http") or not parsed.netloc:
            raise ValueError("SSO URL must be a valid http/https URL with host.")
        return clean


class ProvisionTenantRequest(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    slug: str | None = None
    plan_tier: PlanTier = PlanTier.FREE
    provision_dedicated_realm: bool = False
    sso_config: SsoConfigRequest | None = None


class TenantResponse(BaseModel):
    tenant_id: str
    name: str
    slug: str
    plan_tier: PlanTier
    root_org_unit_id: str
    lifecycle_status: TenantLifecycleStatus
    idp_issuer: str | None
    idp_realm_name: str | None
    created_at_utc: datetime
    updated_at_utc: datetime


class UpdateTenantNameRequest(BaseModel):
    name: str = Field(min_length=1, max_length=255)


class ToggleTenantStatusRequest(BaseModel):
    active: bool


class PlanPromotionRequest(BaseModel):
    target_cell_name: str = Field(min_length=1, max_length=128)
    resolver_ttl_seconds: int = Field(default=DEFAULT_RESOLVER_TTL_SECONDS, ge=0, le=3600)


class PromotionResponse(BaseModel):
    id: str
    tenant_id: str
    target_cell_name: str
    state: PromotionState
    cutover_earliest_at_utc: datetime


def _to_tenant_response(t: SaaSTenant) -> TenantResponse:
    return TenantResponse(
        tenant_id=t.tenant_id,
        name=t.name,
        slug=t.slug,
        plan_tier=t.plan_tier,
        root_org_unit_id=t.root_org_unit_id,
        lifecycle_status=t.lifecycle_status,
        idp_issuer=t.idp_issuer,
        idp_realm_name=t.idp_realm_name,
        created_at_utc=t.created_at_utc,
        updated_at_utc=t.updated_at_utc,
    )


@router.post("", response_model=TenantResponse, status_code=status.HTTP_201_CREATED)
async def provision_tenant(
    body: ProvisionTenantRequest,
    request: Request,
    operator: _TenantsWriteGlobalOp,
) -> TenantResponse:
    await enforce_platform_scope(request, operator)
    key = require_idempotency_key(request)
    rt = require_control_plane_runtime(request)
    sso = (
        EnterpriseSsoConfig(
            protocol=body.sso_config.protocol,
            issuer_url=body.sso_config.issuer_url,
            client_id=body.sso_config.client_id,
            client_secret=body.sso_config.client_secret,
            metadata_url=body.sso_config.metadata_url,
        )
        if body.sso_config is not None
        else None
    )
    res = await ProvisionTenantUseCase(
        tenants=rt.tenants,
        idempotency=rt.idempotency,
        idp_admin=rt.idp_admin,
        clock=rt.clock,
    ).execute(
        ProvisionTenantCommand(
            name=body.name,
            slug=body.slug,
            plan_tier=body.plan_tier,
            idempotency_key=key,
            provision_dedicated_realm=body.provision_dedicated_realm,
            sso_config=sso,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _to_tenant_response(res.unwrap())


@router.get("", response_model=list[TenantResponse])
async def list_tenants(
    request: Request,
    operator: _TenantsReadOp,
) -> list[TenantResponse]:
    await enforce_platform_scope(request, operator)
    rt = require_control_plane_runtime(request)
    return [_to_tenant_response(t) for t in await rt.tenants.list_all()]


@router.patch("/{tenant_id}", response_model=TenantResponse)
async def update_tenant_name(
    tenant_id: str,
    body: UpdateTenantNameRequest,
    request: Request,
    operator: _TenantsWriteScopedOp,
) -> TenantResponse:
    await enforce_tenant_idor(request, operator, tenant_id)
    rt = require_control_plane_runtime(request)
    res = await UpdateTenantNameUseCase(tenants=rt.tenants, clock=rt.clock).execute(
        UpdateTenantNameCommand(tenant_id=tenant_id, name=body.name)
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _to_tenant_response(res.unwrap())


@router.post("/{tenant_id}/status", response_model=TenantResponse)
async def toggle_tenant_status(
    tenant_id: str,
    body: ToggleTenantStatusRequest,
    request: Request,
    operator: _TenantsWriteScopedOp,
) -> TenantResponse:
    await enforce_platform_scope(request, operator)
    rt = require_control_plane_runtime(request)
    res = await ToggleTenantStatusUseCase(
        tenants=rt.tenants, shard_placement=rt.shard_placement, clock=rt.clock
    ).execute(ToggleTenantStatusCommand(tenant_id=tenant_id, active=body.active))
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _to_tenant_response(res.unwrap())


@router.delete("/{tenant_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_tenant(
    tenant_id: str,
    request: Request,
    operator: _TenantsWriteScopedOp,
) -> None:
    await enforce_platform_scope(request, operator)
    rt = require_control_plane_runtime(request)
    res = await DeleteTenantUseCase(tenants=rt.tenants, shard_placement=rt.shard_placement).execute(
        DeleteTenantCommand(tenant_id=tenant_id)
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())


@router.post("/{tenant_id}/cell-promotion", response_model=PromotionResponse)
async def plan_cell_promotion(
    tenant_id: str,
    body: PlanPromotionRequest,
    request: Request,
    operator: _TenantsWriteScopedOp,
) -> PromotionResponse:
    await enforce_platform_scope(request, operator)
    rt = require_control_plane_runtime(request)
    res = await PlanDedicatedCellPromotionUseCase(
        tenants=rt.tenants,
        promotions=rt.promotions,
        shard_placement=rt.shard_placement,
        cache_invalidator=rt.cache_invalidator,
        clock=rt.clock,
    ).execute(
        PlanDedicatedCellPromotionCommand(
            tenant_id=tenant_id,
            target_cell_name=body.target_cell_name,
            resolver_ttl_seconds=body.resolver_ttl_seconds,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    plan = res.unwrap()
    return PromotionResponse(
        id=plan.id,
        tenant_id=plan.tenant_id,
        target_cell_name=plan.target_cell_name,
        state=plan.state,
        cutover_earliest_at_utc=plan.cutover_earliest_at_utc,
    )


@router.post("/{tenant_id}/cell-promotion/finalize", response_model=PromotionResponse)
async def finalize_cell_promotion(
    tenant_id: str,
    request: Request,
    operator: _TenantsWriteScopedOp,
) -> PromotionResponse:
    await enforce_platform_scope(request, operator)
    rt = require_control_plane_runtime(request)
    res = await FinalizeDedicatedCellPromotionUseCase(
        tenants=rt.tenants,
        promotions=rt.promotions,
        shard_placement=rt.shard_placement,
        clock=rt.clock,
    ).execute(FinalizeDedicatedCellPromotionCommand(tenant_id=tenant_id))
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    plan = res.unwrap()
    return PromotionResponse(
        id=plan.id,
        tenant_id=plan.tenant_id,
        target_cell_name=plan.target_cell_name,
        state=plan.state,
        cutover_earliest_at_utc=plan.cutover_earliest_at_utc,
    )


__all__ = ["router"]
