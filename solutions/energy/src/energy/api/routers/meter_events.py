"""Canonical IEC 61968-9 Meter Events HTTP endpoint."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from pydantic import AwareDatetime, BaseModel

from authz import PlatformCapability
from energy.api.application import ListMeterEventsQuery, ListMeterEventsUseCase
from energy.api.state import require_energy_ops_store, require_energy_state
from energy.entities.models import (
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
)
from http_api import AuthenticatedOperator, RequireCapability, raise_http_for_domain_error
from seedwork import JsonDict, unfreeze_json_mapping

router = APIRouter(prefix="/api/v1/meter-events", tags=["meter_events"])


class MeterEventItemResponse(BaseModel):
    id: str
    external_event_id: str
    meter_serial: str
    hes_vendor: str
    event_category: str
    event_type_code: str | None = None
    severity: str
    status: str
    service_point_id: str | None = None
    transformer_id: str | None = None
    feeder_id: str | None = None
    details_json: JsonDict | None = None
    escalation_group_workflow_id: str | None = None
    detected_at_utc: datetime
    escalated_at_utc: datetime | None = None
    resolved_at_utc: datetime | None = None


class MeterEventsListResponse(BaseModel):
    items: list[MeterEventItemResponse]
    total_count: int


@router.get("", response_model=MeterEventsListResponse)
async def list_meter_events(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="meter_event")),
    ],
    q: Annotated[str | None, Query(max_length=256)] = None,
    event_category: Annotated[MeterEventCategory | None, Query()] = None,
    severity: Annotated[MeterEventSeverity | None, Query()] = None,
    status: Annotated[MeterEventStatus | None, Query()] = None,
    hes_vendor: Annotated[str | None, Query(max_length=64)] = None,
    feeder_id: Annotated[str | None, Query(max_length=128)] = None,
    transformer_id: Annotated[str | None, Query(max_length=128)] = None,
    meter_serial: Annotated[str | None, Query(max_length=128)] = None,
    from_utc: Annotated[AwareDatetime | None, Query()] = None,
    to_utc: Annotated[AwareDatetime | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> MeterEventsListResponse:
    state = require_energy_state(request)
    ops_store = require_energy_ops_store(state)
    res = await ListMeterEventsUseCase(ops_store=ops_store).execute(
        ListMeterEventsQuery(
            query=q,
            event_category=event_category,
            severity=severity,
            status=status,
            hes_vendor=hes_vendor,
            feeder_id=feeder_id,
            transformer_id=transformer_id,
            meter_serial=meter_serial,
            from_utc=from_utc,
            to_utc=to_utc,
            limit=limit,
            offset=offset,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()
    return MeterEventsListResponse(
        items=[
            MeterEventItemResponse(
                id=ev.id,
                external_event_id=ev.external_event_id,
                meter_serial=ev.meter_serial,
                hes_vendor=ev.hes_vendor,
                event_category=ev.event_category.value,
                event_type_code=ev.event_type_code,
                severity=ev.severity.value,
                status=ev.status.value,
                service_point_id=ev.service_point_id,
                transformer_id=ev.transformer_id,
                feeder_id=ev.feeder_id,
                details_json=(
                    unfreeze_json_mapping(ev.details_json) if ev.details_json is not None else None
                ),
                escalation_group_workflow_id=ev.escalation_group_workflow_id,
                detected_at_utc=ev.detected_at_utc,
                escalated_at_utc=ev.escalated_at_utc,
                resolved_at_utc=ev.resolved_at_utc,
            )
            for ev in page.items
        ],
        total_count=page.total_count,
    )
