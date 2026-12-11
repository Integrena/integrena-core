"""Pure HTTP FastAPI router for native Workflow Runs & Schedules inspection and audited controls."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, NoReturn

import structlog
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field, field_validator

from api.application.workflows import (
    CancelWorkflowCommand,
    CancelWorkflowUseCase,
    GetWorkflowDetailQuery,
    GetWorkflowDetailUseCase,
    ListSchedulesQuery,
    ListSchedulesUseCase,
    ListWorkflowsQuery,
    ListWorkflowsUseCase,
    PauseScheduleCommand,
    PauseScheduleUseCase,
    TerminateWorkflowCommand,
    TerminateWorkflowUseCase,
    TriggerScheduleCommand,
    TriggerScheduleUseCase,
    UnpauseScheduleCommand,
    UnpauseScheduleUseCase,
)
from api.auth import RequireCapability, get_api_runtime
from api.ports import ApiRuntime, AuthenticatedOperator, WorkflowOperationsPort
from api.routers.errors import raise_http_for_domain_error, require_ops_store
from authz import UtilityCapability
from seedwork import NotFoundError, TransientError
from temporal import WorkflowExecutionStatus

logger = structlog.get_logger(__name__)
router = APIRouter(prefix="/api/v1/workflows", tags=["workflows"])

_RESERVED_WORKFLOW_POST_SUFFIXES: tuple[str, ...] = ("/cancel", "/terminate")
_RESERVED_SCHEDULE_POST_SUFFIXES: tuple[str, ...] = ("/pause", "/unpause", "/trigger")


def _raise_method_not_allowed(message: str, *, allow: str = "POST") -> NoReturn:
    raise HTTPException(
        status_code=405,
        detail={
            "code": "METHOD_NOT_ALLOWED",
            "message": message,
            "remediation_hint": f"Retry this control action using HTTP {allow}.",
        },
        headers={"Allow": allow},
    )


def _require_workflow_ops(runtime: ApiRuntime) -> WorkflowOperationsPort:
    if runtime.workflow_ops is None:
        logger.error("workflow_ops_runtime_not_configured")
        raise_http_for_domain_error(
            TransientError(
                code="TEMPORAL_UNAVAILABLE",
                message="Workflow inspection runtime is not configured.",
                remediation_hint="Verify Temporal client wiring on ApiRuntime.",
            )
        )
    return runtime.workflow_ops


class WorkflowSummaryResponse(BaseModel):
    workflow_id: str
    run_id: str
    workflow_type: str
    status: str
    task_queue: str
    start_time_utc: datetime | None
    close_time_utc: datetime | None
    execution_duration_ms: int | None
    history_length: int


class WorkflowListResponse(BaseModel):
    items: list[WorkflowSummaryResponse]
    next_page_token: str | None


class WorkflowTimelineStepResponse(BaseModel):
    event_id: int
    step_kind: str
    name: str
    status: str
    attempt: int
    timestamp_utc: datetime | None
    duration_ms: int | None
    error_message: str | None


class WorkflowDetailResponse(BaseModel):
    summary: WorkflowSummaryResponse
    steps: list[WorkflowTimelineStepResponse]
    history_truncated: bool
    total_history_length: int


class ScheduleSummaryResponse(BaseModel):
    schedule_id: str
    workflow_type: str
    paused: bool
    notes: str | None
    cadence_label: str
    next_action_utc: datetime | None
    recent_action_count: int


class ScheduleListResponse(BaseModel):
    items: list[ScheduleSummaryResponse]
    next_page_token: str | None


class WorkflowReasonRequest(BaseModel):
    reason: str = Field(..., min_length=5, max_length=500)
    run_id: str | None = Field(default=None, max_length=128)

    @field_validator("reason", mode="before")
    @classmethod
    def _strip_reason(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value


class WorkflowActionResponse(BaseModel):
    status: str
    resource_id: str
    audit_log_id: str


@router.get("", response_model=WorkflowListResponse)
async def list_workflows(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_VIEWER, resource_type="workflows")),
    ],
    status: WorkflowExecutionStatus | None = None,
    workflow_type: str | None = Query(default=None, max_length=128),
    task_queue: str | None = Query(default=None, max_length=128),
    workflow_id_prefix: str | None = Query(default=None, max_length=128),
    page_size: int = Query(default=25, ge=1, le=100),
    next_page_token: str | None = Query(default=None, max_length=4096),
) -> WorkflowListResponse:
    use_case = ListWorkflowsUseCase(workflow_ops=_require_workflow_ops(get_api_runtime(request)))
    res = await use_case.execute(
        ListWorkflowsQuery(
            status=status,
            workflow_type=workflow_type,
            task_queue=task_queue,
            workflow_id_prefix=workflow_id_prefix,
            page_size=page_size,
            next_page_token=next_page_token,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()
    return WorkflowListResponse(
        items=[
            WorkflowSummaryResponse(
                workflow_id=item.workflow_id,
                run_id=item.run_id,
                workflow_type=item.workflow_type,
                status=item.status.value,
                task_queue=item.task_queue,
                start_time_utc=item.start_time_utc,
                close_time_utc=item.close_time_utc,
                execution_duration_ms=item.execution_duration_ms,
                history_length=item.history_length,
            )
            for item in page.items
        ],
        next_page_token=page.next_page_token,
    )


@router.get("/schedules", response_model=ScheduleListResponse)
async def list_schedules(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_VIEWER, resource_type="schedules")),
    ],
    page_size: int = Query(default=25, ge=1, le=100),
    next_page_token: str | None = Query(default=None, max_length=4096),
) -> ScheduleListResponse:
    use_case = ListSchedulesUseCase(workflow_ops=_require_workflow_ops(get_api_runtime(request)))
    res = await use_case.execute(
        ListSchedulesQuery(page_size=page_size, next_page_token=next_page_token)
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()
    return ScheduleListResponse(
        items=[
            ScheduleSummaryResponse(
                schedule_id=item.schedule_id,
                workflow_type=item.workflow_type,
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
                UtilityCapability.OPS_OPERATOR,
                resource_type="schedule",
                resource_id_param="schedule_id",
            )
        ),
    ],
) -> WorkflowActionResponse:
    runtime = get_api_runtime(request)
    use_case = PauseScheduleUseCase(
        workflow_ops=_require_workflow_ops(runtime),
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
                UtilityCapability.OPS_OPERATOR,
                resource_type="schedule",
                resource_id_param="schedule_id",
            )
        ),
    ],
) -> WorkflowActionResponse:
    runtime = get_api_runtime(request)
    use_case = UnpauseScheduleUseCase(
        workflow_ops=_require_workflow_ops(runtime),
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
                UtilityCapability.OPS_OPERATOR,
                resource_type="schedule",
                resource_id_param="schedule_id",
            )
        ),
    ],
) -> WorkflowActionResponse:
    runtime = get_api_runtime(request)
    use_case = TriggerScheduleUseCase(
        workflow_ops=_require_workflow_ops(runtime),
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


@router.post("/{workflow_id:path}/cancel", response_model=WorkflowActionResponse)
async def cancel_workflow(
    workflow_id: str,
    body: WorkflowReasonRequest,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                UtilityCapability.OPS_OPERATOR,
                resource_type="workflow",
                resource_id_param="workflow_id",
            )
        ),
    ],
) -> WorkflowActionResponse:
    if workflow_id.strip("/").startswith("schedules/"):
        raise_http_for_domain_error(
            NotFoundError(
                code="ROUTE_NOT_FOUND",
                message="Schedule control endpoints use /api/v1/workflows/schedules/{schedule_id}/{pause|unpause|trigger}.",
            )
        )
    runtime = get_api_runtime(request)
    use_case = CancelWorkflowUseCase(
        workflow_ops=_require_workflow_ops(runtime),
        ops_store=require_ops_store(runtime),
    )
    res = await use_case.execute(
        CancelWorkflowCommand(
            workflow_id=workflow_id,
            reason=body.reason,
            run_id=body.run_id,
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


@router.post("/{workflow_id:path}/terminate", response_model=WorkflowActionResponse)
async def terminate_workflow(
    workflow_id: str,
    body: WorkflowReasonRequest,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                UtilityCapability.OPS_REPLAY_ADMIN,
                resource_type="workflow",
                resource_id_param="workflow_id",
            )
        ),
    ],
) -> WorkflowActionResponse:
    if workflow_id.strip("/").startswith("schedules/"):
        raise_http_for_domain_error(
            NotFoundError(
                code="ROUTE_NOT_FOUND",
                message="Schedule control endpoints use /api/v1/workflows/schedules/{schedule_id}/{pause|unpause|trigger}.",
            )
        )
    runtime = get_api_runtime(request)
    use_case = TerminateWorkflowUseCase(
        workflow_ops=_require_workflow_ops(runtime),
        ops_store=require_ops_store(runtime),
    )
    res = await use_case.execute(
        TerminateWorkflowCommand(
            workflow_id=workflow_id,
            reason=body.reason,
            run_id=body.run_id,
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


@router.get("/{workflow_id:path}", response_model=WorkflowDetailResponse)
async def get_workflow_detail(
    workflow_id: str,
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                UtilityCapability.OPS_VIEWER,
                resource_type="workflow",
                resource_id_param="workflow_id",
            )
        ),
    ],
    run_id: str | None = Query(default=None, max_length=128),
) -> WorkflowDetailResponse:
    stripped = workflow_id.strip("/")
    if stripped == "schedules":
        raise_http_for_domain_error(
            NotFoundError(
                code="SCHEDULE_NOT_FOUND",
                message="Schedule ID is required.",
            )
        )
    if stripped.startswith("schedules/"):
        if any(stripped.endswith(suffix) for suffix in _RESERVED_SCHEDULE_POST_SUFFIXES):
            _raise_method_not_allowed("Schedule control endpoints require HTTP POST.")
        raise_http_for_domain_error(
            NotFoundError(
                code="ROUTE_NOT_FOUND",
                message="Unknown schedule endpoint path.",
            )
        )
    if any(stripped.endswith(suffix) for suffix in _RESERVED_WORKFLOW_POST_SUFFIXES):
        _raise_method_not_allowed("Workflow control endpoints require HTTP POST.")
    use_case = GetWorkflowDetailUseCase(
        workflow_ops=_require_workflow_ops(get_api_runtime(request))
    )
    res = await use_case.execute(GetWorkflowDetailQuery(workflow_id=workflow_id, run_id=run_id))
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    detail = res.unwrap()
    summary = detail.summary
    return WorkflowDetailResponse(
        summary=WorkflowSummaryResponse(
            workflow_id=summary.workflow_id,
            run_id=summary.run_id,
            workflow_type=summary.workflow_type,
            status=summary.status.value,
            task_queue=summary.task_queue,
            start_time_utc=summary.start_time_utc,
            close_time_utc=summary.close_time_utc,
            execution_duration_ms=summary.execution_duration_ms,
            history_length=summary.history_length,
        ),
        steps=[
            WorkflowTimelineStepResponse(
                event_id=step.event_id,
                step_kind=step.step_kind.value,
                name=step.name,
                status=step.status.value,
                attempt=step.attempt,
                timestamp_utc=step.timestamp_utc,
                duration_ms=step.duration_ms,
                error_message=step.error_message,
            )
            for step in detail.steps
        ],
        history_truncated=detail.history_truncated,
        total_history_length=detail.total_history_length,
    )
