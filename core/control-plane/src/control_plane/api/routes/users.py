"""FastAPI routes for tenant-scoped user membership onboarding and lifecycle."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Request, status
from pydantic import BaseModel, Field

from control_plane.api.deps import (
    enforce_tenant_idor,
    require_control_plane_runtime,
    require_idempotency_key,
)
from control_plane.application import (
    InviteTenantUserCommand,
    InviteTenantUserUseCase,
    RemoveTenantUserCommand,
    RemoveTenantUserUseCase,
    ToggleTenantUserStatusCommand,
    ToggleTenantUserStatusUseCase,
)
from control_plane.domain import ControlPlaneCapability
from http_api import AuthenticatedOperator, RequireCapability, raise_http_for_domain_error

router = APIRouter(
    prefix="/api/v1/control/tenants/{tenant_id}/users",
    tags=["control-plane-users"],
)

_UsersManageOp = Annotated[
    AuthenticatedOperator,
    Depends(
        RequireCapability(
            ControlPlaneCapability.USERS_MANAGE.value,
            resource_type="control_user",
            resource_id_param="tenant_id",
        )
    ),
]


class InviteUserRequest(BaseModel):
    email: str = Field(min_length=3, max_length=320)
    display_name: str = Field(min_length=1, max_length=255)
    role_code: str = Field(min_length=1, max_length=128)
    initial_password: str | None = None


class InvitedUserResponse(BaseModel):
    user_id: str
    tenant_id: str
    email: str
    role_code: str
    idp_realm_name: str
    idp_subject: str


class MembershipResponse(BaseModel):
    id: str
    tenant_id: str
    user_id: str
    role_code: str
    is_active: bool


class ToggleUserStatusRequest(BaseModel):
    active: bool


@router.post("", response_model=InvitedUserResponse, status_code=status.HTTP_201_CREATED)
async def invite_user(
    tenant_id: str,
    body: InviteUserRequest,
    request: Request,
    operator: _UsersManageOp,
) -> InvitedUserResponse:
    await enforce_tenant_idor(request, operator, tenant_id)
    key = require_idempotency_key(request)
    rt = require_control_plane_runtime(request)
    res = await InviteTenantUserUseCase(
        tenants=rt.tenants,
        idempotency=rt.idempotency,
        uow=rt.uow,
        idp_admin=rt.idp_admin,
        clock=rt.clock,
    ).execute(
        InviteTenantUserCommand(
            tenant_id=tenant_id,
            email=body.email,
            display_name=body.display_name,
            role_code=body.role_code,
            idempotency_key=key,
            initial_password=body.initial_password,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    out = res.unwrap()
    return InvitedUserResponse(
        user_id=out.user_id,
        tenant_id=out.tenant_id,
        email=out.email,
        role_code=out.role_code,
        idp_realm_name=out.idp_realm_name,
        idp_subject=out.idp_subject,
    )


@router.get("", response_model=list[MembershipResponse])
async def list_tenant_users(
    tenant_id: str,
    request: Request,
    operator: _UsersManageOp,
) -> list[MembershipResponse]:
    await enforce_tenant_idor(request, operator, tenant_id)
    rt = require_control_plane_runtime(request)
    rows = await rt.memberships.list_for_tenant(tenant_id)
    return [
        MembershipResponse(
            id=m.id,
            tenant_id=m.tenant_id,
            user_id=m.user_id,
            role_code=m.role_code,
            is_active=m.is_active,
        )
        for m in rows
    ]


@router.patch("/{user_id}/status", response_model=MembershipResponse)
async def toggle_user_status(
    tenant_id: str,
    user_id: str,
    body: ToggleUserStatusRequest,
    request: Request,
    operator: _UsersManageOp,
) -> MembershipResponse:
    await enforce_tenant_idor(request, operator, tenant_id)
    rt = require_control_plane_runtime(request)
    res = await ToggleTenantUserStatusUseCase(
        tenants=rt.tenants,
        users=rt.users,
        memberships=rt.memberships,
        external_identities=rt.external_identities,
        idp_admin=rt.idp_admin,
        clock=rt.clock,
    ).execute(
        ToggleTenantUserStatusCommand(tenant_id=tenant_id, user_id=user_id, active=body.active)
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    m = res.unwrap()
    return MembershipResponse(
        id=m.id,
        tenant_id=m.tenant_id,
        user_id=m.user_id,
        role_code=m.role_code,
        is_active=m.is_active,
    )


@router.delete("/{user_id}", status_code=status.HTTP_204_NO_CONTENT)
async def remove_tenant_user(
    tenant_id: str,
    user_id: str,
    request: Request,
    operator: _UsersManageOp,
) -> None:
    await enforce_tenant_idor(request, operator, tenant_id)
    rt = require_control_plane_runtime(request)
    res = await RemoveTenantUserUseCase(
        tenants=rt.tenants,
        memberships=rt.memberships,
        external_identities=rt.external_identities,
        idp_admin=rt.idp_admin,
    ).execute(RemoveTenantUserCommand(tenant_id=tenant_id, user_id=user_id))
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())


__all__ = ["router"]
