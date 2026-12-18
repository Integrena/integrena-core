"""24-hour Grid Integration Health Overview HTTP endpoint."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel

from authz import PlatformCapability
from energy_api_plugin.application import GetHealthOverviewUseCase
from energy_api_plugin.state import require_energy_ops_store, require_energy_state
from http_api import (
    AuthenticatedOperator,
    RequireCapability,
    get_runtime_settings,
    raise_http_for_domain_error,
)

router = APIRouter(tags=["health"])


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


@router.get("/api/v1/health/overview", response_model=HealthOverviewResponse)
async def get_health_overview(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="health_overview")),
    ],
) -> HealthOverviewResponse:
    state = require_energy_state(request)
    ops_store = require_energy_ops_store(state)
    settings = get_runtime_settings(request)
    res = await GetHealthOverviewUseCase(
        ops_store=ops_store,
        utility_id=settings.instance_id,
        env=settings.env.value,
    ).execute()
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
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
