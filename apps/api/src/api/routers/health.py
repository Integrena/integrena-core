"""Health liveness (/healthz), readiness (/readyz), and 24-hour Grid Integration Health Overview."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel

from api.application import GetHealthOverviewUseCase
from api.auth import RequireCapability, get_api_runtime
from api.ports import AuthenticatedOperator
from api.routers.errors import require_ops_store
from authz import AuthzReasonCode, PlatformCapability
from config import CellSettings

router = APIRouter(tags=["health"])


class HealthzResponse(BaseModel):
    """Unauthenticated Kubernetes liveness/readiness response."""

    status: str
    utility_id: str
    env: str


class HealthOverviewResponse(BaseModel):
    """24-hour Grid Integration Health KPI strip."""

    utility_id: str
    env: str
    interval_completeness_pct: float | None = None
    raw_rows_24h: int
    valid_rows_24h: int
    quarantined_rows_24h: int
    duplicate_rows_24h: int = 0
    active_extraction_jobs: int
    open_meter_events: int
    escalated_meter_events: int
    failed_deliveries_24h: int
    computed_at_utc: datetime


@router.get("/healthz", response_model=HealthzResponse)
async def healthz(request: Request) -> HealthzResponse:
    """Lightweight process liveness probe (never checks external dependencies)."""
    settings: CellSettings = request.app.state.settings
    return HealthzResponse(
        status="ok",
        utility_id=settings.utility_id,
        env=settings.env.value,
    )


@router.get("/readyz", response_model=HealthzResponse)
async def readyz(request: Request) -> HealthzResponse:
    """Strict Kubernetes readiness probe: fails closed (503) until Local PDP + DB are ready."""
    settings: CellSettings = request.app.state.settings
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
    if runtime.ops_store is None or not await runtime.ops_store.ping():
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
        utility_id=settings.utility_id,
        env=settings.env.value,
    )


@router.get("/api/v1/health/overview", response_model=HealthOverviewResponse)
async def get_health_overview(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="health_overview")),
    ],
) -> HealthOverviewResponse:
    runtime = get_api_runtime(request)
    ops_store = require_ops_store(runtime)
    settings: CellSettings = request.app.state.settings
    dto = await GetHealthOverviewUseCase(
        ops_store=ops_store,
        utility_id=settings.utility_id,
        env=settings.env.value,
    ).execute()
    return HealthOverviewResponse(
        utility_id=dto.utility_id,
        env=dto.env,
        interval_completeness_pct=dto.interval_completeness_pct,
        raw_rows_24h=dto.raw_rows_24h,
        valid_rows_24h=dto.valid_rows_24h,
        quarantined_rows_24h=dto.quarantined_rows_24h,
        duplicate_rows_24h=dto.duplicate_rows_24h,
        active_extraction_jobs=dto.active_extraction_jobs,
        open_meter_events=dto.open_meter_events,
        escalated_meter_events=dto.escalated_meter_events,
        failed_deliveries_24h=dto.failed_deliveries_24h,
        computed_at_utc=dto.computed_at_utc,
    )
