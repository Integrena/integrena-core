"""FastAPI Router for Utility Holiday/Moratorium Calendar & Remote Device Command Batches."""

from __future__ import annotations

from datetime import date, datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, Field, field_validator

from authz import PlatformCapability
from energy_api_plugin.application import (
    CancelDisconnectBatchCommand,
    CancelDisconnectBatchUseCase,
    CreateCalendarEventCommand,
    CreateCalendarEventUseCase,
    DeleteCalendarEventCommand,
    DeleteCalendarEventUseCase,
    ListCalendarEventsQuery,
    ListCalendarEventsUseCase,
    ListDeviceCommandBatchesQuery,
    ListDeviceCommandBatchesUseCase,
)
from energy_api_plugin.state import (
    require_energy_ops_store,
    require_energy_state,
    require_host_platform_ops_store,
)
from energy_canonical import (
    CalendarEventKind,
    DeviceCommandBatch,
    UtilityCalendarEvent,
)
from http_api import AuthenticatedOperator, RequireCapability, raise_http_for_domain_error
from seedwork import TransientError

router = APIRouter(prefix="/api/v1/energy", tags=["energy-operations"])


class CalendarEventResponse(BaseModel):
    id: str
    event_date: date
    kind: str
    name: str
    scope_feeder_id: str | None = None
    is_active: bool
    created_at_utc: datetime


class CalendarEventListResponse(BaseModel):
    items: list[CalendarEventResponse]


class CreateCalendarEventRequest(BaseModel):
    event_date: date
    kind: CalendarEventKind
    name: str = Field(..., min_length=1, max_length=160)
    scope_feeder_id: str | None = Field(default=None, max_length=128)
    is_active: bool = True
    reason: str = Field(..., min_length=5, max_length=500)

    @field_validator("reason", mode="before")
    @classmethod
    def _strip_reason(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value


class DeleteCalendarEventResponse(BaseModel):
    deleted: bool
    event_id: str


class DeviceCommandBatchResponse(BaseModel):
    id: str
    external_batch_id: str
    source_system: str
    source_transport: str
    command_type: str
    response_mode: str
    callback_transport: str
    callback_target: str | None = None
    policy_key: str
    status: str
    temporal_workflow_id: str | None = None
    raw_event_id: str | None = None
    expires_at_utc: datetime
    total_count: int
    succeeded_count: int
    failed_count: int
    skipped_count: int
    blocked_count: int
    expired_count: int
    cancelled_count: int = 0
    created_at_utc: datetime
    completed_at_utc: datetime | None = None


class DeviceCommandBatchListResponse(BaseModel):
    items: list[DeviceCommandBatchResponse]
    total_count: int


class CancelCommandBatchRequest(BaseModel):
    reason: str = Field(..., min_length=5, max_length=500)


class CancelCommandBatchResponse(BaseModel):
    batch_id: str
    workflow_id: str
    signal_delivered: bool


def _to_calendar_response(ev: UtilityCalendarEvent) -> CalendarEventResponse:
    return CalendarEventResponse(
        id=ev.id,
        event_date=ev.event_date,
        kind=ev.kind.value,
        name=ev.name,
        scope_feeder_id=ev.scope_feeder_id,
        is_active=ev.is_active,
        created_at_utc=ev.created_at_utc,
    )


def _to_batch_response(batch: DeviceCommandBatch) -> DeviceCommandBatchResponse:
    return DeviceCommandBatchResponse(
        id=batch.id,
        external_batch_id=batch.external_batch_id,
        source_system=batch.source_system,
        source_transport=batch.source_transport.value,
        command_type=batch.command_type.value,
        response_mode=batch.response_mode.value,
        callback_transport=batch.callback_transport.value,
        callback_target=batch.callback_target,
        policy_key=batch.policy_key,
        status=batch.status.value,
        temporal_workflow_id=batch.temporal_workflow_id,
        raw_event_id=batch.raw_event_id,
        expires_at_utc=batch.expires_at_utc,
        total_count=batch.total_count,
        succeeded_count=batch.succeeded_count,
        failed_count=batch.failed_count,
        skipped_count=batch.skipped_count,
        blocked_count=batch.blocked_count,
        expired_count=batch.expired_count,
        cancelled_count=batch.cancelled_count,
        created_at_utc=batch.created_at_utc,
        completed_at_utc=batch.completed_at_utc,
    )


@router.get("/calendar", response_model=CalendarEventListResponse)
async def list_calendar_events(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="utility_calendar_event")
        ),
    ],
    start_date: Annotated[date | None, Query()] = None,
    end_date: Annotated[date | None, Query()] = None,
    active_only: Annotated[bool, Query()] = True,
) -> CalendarEventListResponse:
    state = require_energy_state(request)
    if state.disconnect_policy_repo is None:
        raise_http_for_domain_error(
            TransientError(
                code="CALENDAR_REPO_UNAVAILABLE",
                message="Utility calendar repository is not configured on this API instance.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    res = await ListCalendarEventsUseCase(policy_repo=state.disconnect_policy_repo).execute(
        ListCalendarEventsQuery(
            start_date=start_date,
            end_date=end_date,
            active_only=active_only,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return CalendarEventListResponse(items=[_to_calendar_response(ev) for ev in res.unwrap()])


@router.post("/calendar", response_model=CalendarEventResponse, status_code=201)
async def create_calendar_event(
    request: Request,
    body: CreateCalendarEventRequest,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR, resource_type="utility_calendar_event"
            )
        ),
    ],
) -> CalendarEventResponse:
    state = require_energy_state(request)
    platform_ops_store = require_host_platform_ops_store(request)
    if state.disconnect_policy_repo is None:
        raise_http_for_domain_error(
            TransientError(
                code="CALENDAR_REPO_UNAVAILABLE",
                message="Utility calendar repository is not configured on this API instance.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    res = await CreateCalendarEventUseCase(
        policy_repo=state.disconnect_policy_repo,
        platform_ops_store=platform_ops_store,
    ).execute(
        CreateCalendarEventCommand(
            event_date=body.event_date,
            kind=body.kind,
            name=body.name,
            scope_feeder_id=body.scope_feeder_id,
            is_active=body.is_active,
            reason=body.reason,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _to_calendar_response(res.unwrap())


@router.delete("/calendar/{event_id}", response_model=DeleteCalendarEventResponse)
async def delete_calendar_event(
    request: Request,
    event_id: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_REPLAY_ADMIN,
                resource_type="utility_calendar_event",
                resource_id_param="event_id",
            )
        ),
    ],
    reason: Annotated[str, Query(min_length=5, max_length=500)],
) -> DeleteCalendarEventResponse:
    state = require_energy_state(request)
    platform_ops_store = require_host_platform_ops_store(request)
    if state.disconnect_policy_repo is None:
        raise_http_for_domain_error(
            TransientError(
                code="CALENDAR_REPO_UNAVAILABLE",
                message="Utility calendar repository is not configured on this API instance.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    res = await DeleteCalendarEventUseCase(
        policy_repo=state.disconnect_policy_repo,
        platform_ops_store=platform_ops_store,
    ).execute(
        DeleteCalendarEventCommand(event_id=event_id, reason=reason),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return DeleteCalendarEventResponse(deleted=res.unwrap(), event_id=event_id.strip())


@router.get("/command-batches", response_model=DeviceCommandBatchListResponse)
async def list_device_command_batches(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="device_command_batch")
        ),
    ],
    status: Annotated[str | None, Query(max_length=64)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> DeviceCommandBatchListResponse:
    state = require_energy_state(request)
    ops_store = require_energy_ops_store(state)
    res = await ListDeviceCommandBatchesUseCase(ops_store=ops_store).execute(
        ListDeviceCommandBatchesQuery(status=status, limit=limit, offset=offset)
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()
    return DeviceCommandBatchListResponse(
        items=[_to_batch_response(b) for b in page.items],
        total_count=page.total_count,
    )


@router.post("/command-batches/{batch_id}/cancel", response_model=CancelCommandBatchResponse)
async def cancel_device_command_batch(
    request: Request,
    batch_id: str,
    body: CancelCommandBatchRequest,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="device_command_batch",
                resource_id_param="batch_id",
            )
        ),
    ],
) -> CancelCommandBatchResponse:
    state = require_energy_state(request)
    platform_ops_store = require_host_platform_ops_store(request)
    if state.device_command_repo is None:
        raise_http_for_domain_error(
            TransientError(
                code="DEVICE_COMMAND_REPO_UNAVAILABLE",
                message="Device command repository is not configured on this API instance.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    res = await CancelDisconnectBatchUseCase(
        command_repo=state.device_command_repo,
        ingress_dispatcher=state.ingress_dispatcher,
        platform_ops_store=platform_ops_store,
    ).execute(
        CancelDisconnectBatchCommand(batch_id=batch_id, reason=body.reason),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    return CancelCommandBatchResponse(
        batch_id=dto.batch_id,
        workflow_id=dto.workflow_id,
        signal_delivered=dto.signal_delivered,
    )
