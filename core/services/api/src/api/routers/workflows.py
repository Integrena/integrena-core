"""Pure HTTP FastAPI router for native Workflow Runs & Schedules inspection and audited controls."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Annotated, NoReturn

import structlog
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field, field_validator

from api.application.workflow_context import (
    GetWorkflowPipelineContextQuery,
    GetWorkflowPipelineContextUseCase,
)
from api.application.workflows import (
    CancelWorkflowCommand,
    CancelWorkflowUseCase,
    GetWorkflowDetailQuery,
    GetWorkflowDetailUseCase,
    ListSchedulesQuery,
    ListSchedulesUseCase,
    ListWorkflowCatalogUseCase,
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
    WorkflowPresentationResolver,
    workflow_types_for_category,
)
from api.ports import (
    ApiRuntime,
    AuthenticatedOperator,
    PiiVisibilityMode,
    WorkflowOperationsPort,
    resolve_plugin_bundle,
)
from api.runtime import get_api_runtime, require_ops_store
from audit import (
    OperatorAuditEntry,
    PlatformAuditAction,
)
from authz import PlatformCapability
from http_api import (
    RecordLineageDeliveryResponse,
    RecordRawEventLineageResponse,
    RequireCapability,
    raise_http_for_domain_error,
    resolve_resource_pii_visibility_mode,
    serialize_delivery_lineage,
    serialize_raw_event_lineage,
)
from seedwork import NotFoundError, TransientError
from temporal import (
    WorkflowCatalogEntryDto,
    WorkflowCategory,
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowScheduleSummary,
)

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
    display_name: str
    category: str
    trigger_label: str
    target_summary: str | None = None
    status: str
    task_queue: str
    start_time_utc: datetime | None
    close_time_utc: datetime | None
    execution_duration_ms: int | None
    history_length: int


class WorkflowListResponse(BaseModel):
    items: list[WorkflowSummaryResponse]
    next_page_token: str | None


class WorkflowCatalogItemResponse(BaseModel):
    workflow_type: str
    display_name: str
    category: str
    trigger_kind: str
    task_queue: str
    description: str
    latest_run_id: str | None = None
    latest_run_status: str | None = None
    latest_run_started_at_utc: datetime | None = None


class WorkflowCatalogListResponse(BaseModel):
    items: list[WorkflowCatalogItemResponse]


class WorkflowTimelineStepResponse(BaseModel):
    event_id: int
    step_kind: str
    name: str
    status: str
    attempt: int
    timestamp_utc: datetime | None
    duration_ms: int | None
    error_message: str | None


class WorkflowBatchRecordResponse(BaseModel):
    entity_key: str
    record_id: str
    display_key: str
    secondary_key: str | None = None
    summary: str | None = None
    status: str | None = None
    delivery_status: str | None = None


class WorkflowDetailResponse(BaseModel):
    summary: WorkflowSummaryResponse
    steps: list[WorkflowTimelineStepResponse]
    history_truncated: bool
    total_history_length: int
    correlation_id: str | None = None
    raw_event: RecordRawEventLineageResponse | None = None
    deliveries: list[RecordLineageDeliveryResponse] = Field(default_factory=list)
    batch_records: list[WorkflowBatchRecordResponse] = Field(default_factory=list)


class ScheduleSummaryResponse(BaseModel):
    schedule_id: str
    workflow_type: str
    display_name: str
    category: str
    target_summary: str | None = None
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


async def _build_presentation_resolver(
    runtime: ApiRuntime,
    *,
    needs_connection_lookup: bool = True,
) -> WorkflowPresentationResolver:
    bundle = resolve_plugin_bundle(runtime)
    plugin_presenter = runtime.plugin_extensions.workflow_presentation_resolver
    if not needs_connection_lookup or runtime.connection_repo is None:
        return WorkflowPresentationResolver(
            workflow_catalog=bundle.workflow_catalog,
            presentation_resolver=plugin_presenter,
        )
    connections = await runtime.connection_repo.list_connections()
    entities = await runtime.connection_repo.list_all_entities()
    return WorkflowPresentationResolver(
        connections=connections,
        entities=entities,
        workflow_catalog=bundle.workflow_catalog,
        presentation_resolver=plugin_presenter,
    )


def _sync_workflow_types(
    workflow_catalog: Sequence[WorkflowCatalogEntryDto],
) -> frozenset[str]:
    return frozenset(
        workflow_types_for_category(WorkflowCategory.CONNECTION_SYNC, catalog=workflow_catalog)
    )


def _needs_sync_lookup_for_workflows(
    items: tuple[WorkflowExecutionSummary, ...],
    *,
    sync_workflow_types: frozenset[str] = frozenset(),
) -> bool:
    return any(
        item.workflow_id.startswith("sync:") or item.workflow_type in sync_workflow_types
        for item in items
    )


def _needs_sync_lookup_for_schedules(
    items: tuple[WorkflowScheduleSummary, ...],
    *,
    sync_workflow_types: frozenset[str] = frozenset(),
) -> bool:
    return any(
        item.schedule_id.startswith("sync-sched-") or item.workflow_type in sync_workflow_types
        for item in items
    )


@router.get("/catalog", response_model=WorkflowCatalogListResponse)
async def list_workflow_catalog(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="workflows")),
    ],
) -> WorkflowCatalogListResponse:
    runtime = get_api_runtime(request)
    bundle = resolve_plugin_bundle(runtime)
    use_case = ListWorkflowCatalogUseCase(
        workflow_ops=_require_workflow_ops(runtime),
        catalog=bundle.workflow_catalog,
    )
    res = await use_case.execute()
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return WorkflowCatalogListResponse(
        items=[
            WorkflowCatalogItemResponse(
                workflow_type=item.workflow_type,
                display_name=item.display_name,
                category=item.category.value,
                trigger_kind=item.trigger_kind.value,
                task_queue=item.task_queue,
                description=item.description,
                latest_run_id=item.latest_run_id,
                latest_run_status=(
                    item.latest_run_status.value if item.latest_run_status is not None else None
                ),
                latest_run_started_at_utc=item.latest_run_started_at_utc,
            )
            for item in res.unwrap()
        ]
    )


@router.get("", response_model=WorkflowListResponse)
async def list_workflows(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="workflows")),
    ],
    status: WorkflowExecutionStatus | None = None,
    category: WorkflowCategory | None = None,
    workflow_type: str | None = Query(default=None, max_length=128),
    task_queue: str | None = Query(default=None, max_length=128),
    workflow_id_prefix: str | None = Query(default=None, max_length=128),
    page_size: int = Query(default=25, ge=1, le=100),
    next_page_token: str | None = Query(default=None, max_length=4096),
) -> WorkflowListResponse:
    runtime = get_api_runtime(request)
    bundle = resolve_plugin_bundle(runtime)
    workflow_ops = _require_workflow_ops(runtime)
    use_case = ListWorkflowsUseCase(workflow_ops=workflow_ops)

    cat_types = (
        workflow_types_for_category(category, catalog=bundle.workflow_catalog)
        if category is not None and workflow_type is None
        else None
    )
    if cat_types is not None and not cat_types:
        return WorkflowListResponse(items=[], next_page_token=None)
    res = await use_case.execute(
        ListWorkflowsQuery(
            status=status,
            workflow_type=workflow_type,
            workflow_types=cat_types,
            task_queue=task_queue,
            workflow_id_prefix=workflow_id_prefix,
            page_size=page_size,
            next_page_token=next_page_token,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()
    raw_items = page.items
    out_next_token = page.next_page_token
    sync_types = _sync_workflow_types(bundle.workflow_catalog)
    resolver = await _build_presentation_resolver(
        runtime,
        needs_connection_lookup=_needs_sync_lookup_for_workflows(
            raw_items,
            sync_workflow_types=sync_types,
        ),
    )

    enriched: list[WorkflowSummaryResponse] = []
    for item in raw_items:
        pres = resolver.resolve_run(item)
        if category is not None and pres.category is not category:
            continue
        enriched.append(
            WorkflowSummaryResponse(
                workflow_id=item.workflow_id,
                run_id=item.run_id,
                workflow_type=item.workflow_type,
                display_name=pres.display_name,
                category=pres.category.value,
                trigger_label=pres.trigger_label,
                target_summary=pres.target_summary,
                status=item.status.value,
                task_queue=item.task_queue,
                start_time_utc=item.start_time_utc,
                close_time_utc=item.close_time_utc,
                execution_duration_ms=item.execution_duration_ms,
                history_length=item.history_length,
            )
        )
    return WorkflowListResponse(
        items=enriched,
        next_page_token=out_next_token,
    )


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
    use_case = ListSchedulesUseCase(workflow_ops=_require_workflow_ops(runtime))
    res = await use_case.execute(
        ListSchedulesQuery(page_size=page_size, next_page_token=next_page_token)
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    page = res.unwrap()
    bundle = resolve_plugin_bundle(runtime)
    sync_types = _sync_workflow_types(bundle.workflow_catalog)
    resolver = await _build_presentation_resolver(
        runtime,
        needs_connection_lookup=_needs_sync_lookup_for_schedules(
            page.items,
            sync_workflow_types=sync_types,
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
                PlatformCapability.OPS_OPERATOR,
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
                PlatformCapability.OPS_OPERATOR,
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
                PlatformCapability.OPS_OPERATOR,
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
                PlatformCapability.OPS_REPLAY_ADMIN,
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
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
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
    runtime = get_api_runtime(request)
    use_case = GetWorkflowDetailUseCase(workflow_ops=_require_workflow_ops(runtime))
    res = await use_case.execute(GetWorkflowDetailQuery(workflow_id=workflow_id, run_id=run_id))
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    detail = res.unwrap()
    summary = detail.summary
    bundle = resolve_plugin_bundle(runtime)
    sync_types = _sync_workflow_types(bundle.workflow_catalog)
    resolver = await _build_presentation_resolver(
        runtime,
        needs_connection_lookup=_needs_sync_lookup_for_workflows(
            (summary,),
            sync_workflow_types=sync_types,
        ),
    )
    pres = resolver.resolve_run(summary)
    pipeline_ctx = (
        await GetWorkflowPipelineContextUseCase(
            platform_ops_store=runtime.platform_ops_store,
            enricher=runtime.plugin_extensions.workflow_pipeline_enricher,
        ).execute(
            GetWorkflowPipelineContextQuery(
                workflow_id=summary.workflow_id,
                workflow_type=summary.workflow_type,
            )
        )
        if runtime.platform_ops_store is not None
        else None
    )
    # Fail CLOSED by default: only allowlisted non-PII workflows expose payloads
    # without PII_VIEWER + audit-first PII_RECORD_VIEW.
    pipeline_visibility = PiiVisibilityMode.MASKED
    if summary.workflow_type in bundle.non_pii_workflow_types:
        pipeline_visibility = PiiVisibilityMode.UNMASKED
    elif runtime.platform_ops_store is not None:
        pii_mode = await resolve_resource_pii_visibility_mode(
            request,
            operator=operator,
            resource_type=f"workflow:{summary.workflow_type}",
            resource_id=summary.workflow_id,
        )
        if pii_mode is PiiVisibilityMode.UNMASKED:
            audit_res = await runtime.platform_ops_store.append_audit_log(
                OperatorAuditEntry.create(
                    actor_subject=operator.subject,
                    action=PlatformAuditAction.PII_RECORD_VIEW.value,
                    resource_type=f"workflow:{summary.workflow_type}",
                    resource_id=summary.workflow_id,
                    reason="Viewed unmasked pipeline payload on workflow detail",
                    metadata=operator.audit_context_metadata(),
                )
            )
            if audit_res.is_err:
                raise_http_for_domain_error(audit_res.unwrap_err())
            pipeline_visibility = PiiVisibilityMode.UNMASKED

    return WorkflowDetailResponse(
        summary=WorkflowSummaryResponse(
            workflow_id=summary.workflow_id,
            run_id=summary.run_id,
            workflow_type=summary.workflow_type,
            display_name=pres.display_name,
            category=pres.category.value,
            trigger_label=pres.trigger_label,
            target_summary=pres.target_summary,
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
        correlation_id=pipeline_ctx.correlation_id if pipeline_ctx is not None else None,
        raw_event=(
            serialize_raw_event_lineage(pipeline_ctx.raw_event, visibility_mode=pipeline_visibility)
            if pipeline_ctx is not None and pipeline_ctx.raw_event is not None
            else None
        ),
        deliveries=(
            [
                serialize_delivery_lineage(d, visibility_mode=pipeline_visibility)
                for d in pipeline_ctx.deliveries
            ]
            if pipeline_ctx is not None
            else []
        ),
        batch_records=(
            [
                WorkflowBatchRecordResponse(
                    entity_key=r.entity_key,
                    record_id=r.record_id,
                    display_key=r.display_key,
                    secondary_key=r.secondary_key,
                    summary=r.summary,
                    status=r.status,
                    delivery_status=r.delivery_status,
                )
                for r in pipeline_ctx.batch_records
            ]
            if pipeline_ctx is not None
            else []
        ),
    )
