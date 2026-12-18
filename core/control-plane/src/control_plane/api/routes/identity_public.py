"""Unauthenticated anti-enumeration Home Realm Discovery endpoint."""

from __future__ import annotations

from fastapi import APIRouter, Request
from pydantic import BaseModel, Field

from control_plane.api.deps import require_control_plane_runtime
from identity.application import ResolveHomeRealmCommand

router = APIRouter(prefix="/api/v1/identity", tags=["control-plane-identity"])


class HomeRealmRequest(BaseModel):
    email: str = Field(min_length=3, max_length=320)


class HomeRealmResponse(BaseModel):
    realm: str
    issuer: str
    client_id: str
    require_sso: bool
    sso_provider: str | None = None
    tenant_id: str | None = None
    login_hint: str | None = None


@router.post("/home-realm", response_model=HomeRealmResponse)
async def resolve_home_realm(body: HomeRealmRequest, request: Request) -> HomeRealmResponse:
    rt = require_control_plane_runtime(request)
    decision = await rt.hrd_use_case.execute(ResolveHomeRealmCommand(email=body.email))
    return HomeRealmResponse(
        realm=decision.realm,
        issuer=decision.issuer,
        client_id=decision.client_id,
        require_sso=decision.require_sso,
        sso_provider=decision.sso_provider,
        tenant_id=decision.tenant_id,
        login_hint=decision.login_hint,
    )


__all__ = ["router"]
