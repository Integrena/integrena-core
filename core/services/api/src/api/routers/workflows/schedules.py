"""Workflow schedules listing and audited pause/unpause/trigger endpoints."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request

from api.application.workflows import (
    ListSchedulesQuery,
    ListSchedulesUseCase,
    PauseScheduleCommand,
    PauseScheduleUseCase,
    TriggerScheduleCommand,
    TriggerScheduleUseCase,
    UnpauseScheduleCommand,
    UnpauseScheduleUseCase,
)
from api.ports import AuthenticatedOperator, resolve_module_catalog
from api.routers.workflows._shared import (
    ScheduleListResponse,
    ScheduleSummaryResponse,
    WorkflowActionResponse,
    WorkflowReasonRequest,
    build_presentation_resolver,
    needs_sync_lookup_for_schedules,
    require_workflow_ops,
    sync_workflow_types,
)
from api.runtime import get_api_runtime, require_ops_store
from authz import PlatformCapability
from http_api import RequireCapability, raise_http_for_domain_error

router = APIRouter(prefix="/api/v1/workflows", tags=["workflows"])


@router.get("/schedules", response_model=ScheduleListResponse)
async def list_schedules(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="schedules")),
    ],
    page_size: int = Query(default=25, ge=1, le=100),
    next_page_token: str | None = Query(default=None, max_length=4096),
) -> ScheduleListResponse:
    runtime = get_api_runtime(request)
    use_case = ListSchedulesUseCase(workflow_ops=require_workflow_ops(runtime))
    res = await use_case.execute(
        ListSchedulesQuery(page_size=page_size, next_page_token=next_page_token)
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()
    bundle = resolve_module_catalog(runtime)
    sync_types = sync_workflow_types(bundle.workflow_catalog)
    resolver = await build_presentation_resolver(
        runtime,
        needs_connection_lookup=needs_sync_lookup_for_schedules(
            page.items,
            sync_workflow_types_set=sync_types,
        ),
    )
    return ScheduleListResponse(
        items=[
            ScheduleSummaryResponse(
                schedule_id=item.schedule_id,
                workflow_type=item.workflow_type,
                display_name=(pres := resolver.resolve_schedule(item)).display_name,
                category=pres.category.value,
                target_summary=pres.target_summary,
                paused=item.paused,
                notes=item.notes,
                cadence_label=item.cadence_label,
                next_action_utc=item.next_action_utc,
                recent_action_count=item.recent_action_count,
            )
            for item in page.items
        ],
        next_page_token=page.next_page_token,
    )


@router.post("/schedules/{schedule_id:path}/pause", response_model=WorkflowActionResponse)
async def pause_schedule(
    schedule_id: str,
    body: WorkflowReasonRequest,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="schedule",
                resource_id_param="schedule_id",
            )
        ),
    ],
) -> WorkflowActionResponse:
    runtime = get_api_runtime(request)
    use_case = PauseScheduleUseCase(
        workflow_ops=require_workflow_ops(runtime),
        ops_store=require_ops_store(runtime),
    )
    res = await use_case.execute(
        PauseScheduleCommand(
            schedule_id=schedule_id,
            reason=body.reason,
            operator=operator,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    out = res.unwrap()
    return WorkflowActionResponse(
        status=out.status.value,
        resource_id=out.resource_id,
        audit_log_id=out.audit_log_id,
    )


@router.post("/schedules/{schedule_id:path}/unpause", response_model=WorkflowActionResponse)
async def unpause_schedule(
    schedule_id: str,
    body: WorkflowReasonRequest,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="schedule",
                resource_id_param="schedule_id",
            )
        ),
    ],
) -> WorkflowActionResponse:
    runtime = get_api_runtime(request)
    use_case = UnpauseScheduleUseCase(
        workflow_ops=require_workflow_ops(runtime),
        ops_store=require_ops_store(runtime),
    )
    res = await use_case.execute(
        UnpauseScheduleCommand(
            schedule_id=schedule_id,
            reason=body.reason,
            operator=operator,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    out = res.unwrap()
    return WorkflowActionResponse(
        status=out.status.value,
        resource_id=out.resource_id,
        audit_log_id=out.audit_log_id,
    )


@router.post(
    "/schedules/{schedule_id:path}/trigger",
    response_model=WorkflowActionResponse,
    status_code=202,
)
async def trigger_schedule(
    schedule_id: str,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="schedule",
                resource_id_param="schedule_id",
            )
        ),
    ],
) -> WorkflowActionResponse:
    runtime = get_api_runtime(request)
    use_case = TriggerScheduleUseCase(
        workflow_ops=require_workflow_ops(runtime),
        ops_store=require_ops_store(runtime),
    )
    res = await use_case.execute(TriggerScheduleCommand(schedule_id=schedule_id, operator=operator))
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    out = res.unwrap()
    return WorkflowActionResponse(
        status=out.status.value,
        resource_id=out.resource_id,
        audit_log_id=out.audit_log_id,
    )
