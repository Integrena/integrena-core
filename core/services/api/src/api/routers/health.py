"""Health liveness (/healthz) and strict fail-closed readiness (/readyz) endpoints."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel

from api.runtime import get_api_runtime
from authz import AuthzReasonCode
from http_api import get_runtime_settings

router = APIRouter(tags=["health"])


class HealthzResponse(BaseModel):
    """Unauthenticated Kubernetes liveness/readiness response."""

    status: str
    instance_id: str
    env: str


@router.get("/healthz", response_model=HealthzResponse)
async def healthz(request: Request) -> HealthzResponse:
    """Lightweight process liveness probe (never checks external dependencies)."""
    settings = get_runtime_settings(request)
    return HealthzResponse(
        status="ok",
        instance_id=settings.instance_id,
        env=settings.env.value,
    )


@router.get("/readyz", response_model=HealthzResponse)
async def readyz(request: Request) -> HealthzResponse:
    """Strict Kubernetes readiness probe: fails closed (503) until Local PDP + DB are ready."""
    settings = get_runtime_settings(request)
    runtime = get_api_runtime(request)
    if runtime.authz_runtime is None:
        raise HTTPException(
            status_code=503,
            detail={
                "code": AuthzReasonCode.DENIED_PDP_UNAVAILABLE.value,
                "message": "Readiness check failed: Authorization PDP runtime is not configured.",
                "remediation_hint": "Verify OIDC and Local PDP startup wiring.",
            },
        )
    if runtime.readiness_probe is not None:
        is_ready = await runtime.readiness_probe.ping()
    elif runtime.platform_ops_store is not None:
        is_ready = await runtime.platform_ops_store.ping()
    else:
        is_ready = False
    if not is_ready:
        raise HTTPException(
            status_code=503,
            detail={
                "code": "OPS_STORE_UNAVAILABLE",
                "message": "Readiness check failed: Operational PostgreSQL database is unreachable.",
                "remediation_hint": "Verify INTEGRENA_DATABASE_URL and PostgreSQL health.",
            },
        )
    return HealthzResponse(
        status="ready",
        instance_id=settings.instance_id,
        env=settings.env.value,
    )
