"""Grid Outages and Feeder/Transformer Escalations HTTP endpoint."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from pydantic import AwareDatetime, BaseModel

from api.application import ListOutagesQuery, ListOutagesUseCase
from api.auth import RequireCapability, get_api_runtime
from api.ports import AuthenticatedOperator
from api.routers.errors import require_ops_store
from authz import UtilityCapability
from energy_canonical import OutageStatus

router = APIRouter(prefix="/api/v1/outages", tags=["outages"])


class OutageItemResponse(BaseModel):
    id: str
    external_outage_id: str
    meter_serial: str
    hes_vendor: str
    severity: str
    status: str
    service_point_id: str | None = None
    transformer_id: str | None = None
    feeder_id: str | None = None
    escalation_group_workflow_id: str | None = None
    detected_at_utc: datetime
    escalated_at_utc: datetime | None = None
    restored_at_utc: datetime | None = None


class OutagesListResponse(BaseModel):
    items: list[OutageItemResponse]
    total_count: int


@router.get("", response_model=OutagesListResponse)
async def list_outages(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_VIEWER, resource_type="outage")),
    ],
    status: Annotated[OutageStatus | None, Query()] = None,
    feeder_id: Annotated[str | None, Query()] = None,
    transformer_id: Annotated[str | None, Query()] = None,
    meter_serial: Annotated[str | None, Query()] = None,
    from_utc: Annotated[AwareDatetime | None, Query()] = None,
    to_utc: Annotated[AwareDatetime | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> OutagesListResponse:
    runtime = get_api_runtime(request)
    ops_store = require_ops_store(runtime)
    page = await ListOutagesUseCase(ops_store=ops_store).execute(
        ListOutagesQuery(
            status=status,
            feeder_id=feeder_id,
            transformer_id=transformer_id,
            meter_serial=meter_serial,
            from_utc=from_utc,
            to_utc=to_utc,
            limit=limit,
            offset=offset,
        )
    )
    return OutagesListResponse(
        items=[
            OutageItemResponse(
                id=o.id,
                external_outage_id=o.external_outage_id,
                meter_serial=o.meter_serial,
                hes_vendor=o.hes_vendor,
                severity=o.severity.value,
                status=o.status.value,
                service_point_id=o.service_point_id,
                transformer_id=o.transformer_id,
                feeder_id=o.feeder_id,
                escalation_group_workflow_id=o.escalation_group_workflow_id,
                detected_at_utc=o.detected_at_utc,
                escalated_at_utc=o.escalated_at_utc,
                restored_at_utc=o.restored_at_utc,
            )
            for o in page.items
        ],
        total_count=page.total_count,
    )
