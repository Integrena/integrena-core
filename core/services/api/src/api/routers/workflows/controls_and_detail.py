"""Workflow instance detail inspection and audited cancel/terminate control endpoints."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request

from api.application.workflow_context import (
    GetWorkflowPipelineContextQuery,
    GetWorkflowPipelineContextUseCase,
)
from api.application.workflows import (
    CancelWorkflowCommand,
    CancelWorkflowUseCase,
    GetWorkflowDetailQuery,
    GetWorkflowDetailUseCase,
    TerminateWorkflowCommand,
    TerminateWorkflowUseCase,
)
from api.ports import AuthenticatedOperator, PiiVisibilityMode, resolve_module_catalog
from api.routers.workflows._shared import (
    RESERVED_SCHEDULE_POST_SUFFIXES,
    RESERVED_WORKFLOW_POST_SUFFIXES,
    WorkflowActionResponse,
    WorkflowBatchRecordResponse,
    WorkflowDetailResponse,
    WorkflowReasonRequest,
    WorkflowSummaryResponse,
    WorkflowTimelineStepResponse,
    build_presentation_resolver,
    needs_sync_lookup_for_workflows,
    raise_method_not_allowed,
    require_workflow_ops,
    sync_workflow_types,
)
from api.runtime import get_api_runtime, require_ops_store
from audit import OperatorAuditEntry, PlatformAuditAction
from authz import PlatformCapability
from http_api import (
    RequireCapability,
    raise_http_for_domain_error,
    resolve_resource_pii_visibility_mode,
    serialize_delivery_lineage,
    serialize_raw_event_lineage,
)
from seedwork import NotFoundError

router = APIRouter(prefix="/api/v1/workflows", tags=["workflows"])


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
        workflow_ops=require_workflow_ops(runtime),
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
        workflow_ops=require_workflow_ops(runtime),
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
        if any(stripped.endswith(suffix) for suffix in RESERVED_SCHEDULE_POST_SUFFIXES):
            raise_method_not_allowed("Schedule control endpoints require HTTP POST.")
        raise_http_for_domain_error(
            NotFoundError(
                code="ROUTE_NOT_FOUND",
                message="Unknown schedule endpoint path.",
            )
        )
    if any(stripped.endswith(suffix) for suffix in RESERVED_WORKFLOW_POST_SUFFIXES):
        raise_method_not_allowed("Workflow control endpoints require HTTP POST.")
    runtime = get_api_runtime(request)
    use_case = GetWorkflowDetailUseCase(workflow_ops=require_workflow_ops(runtime))
    res = await use_case.execute(GetWorkflowDetailQuery(workflow_id=workflow_id, run_id=run_id))
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    detail = res.unwrap()
    summary = detail.summary
    bundle = resolve_module_catalog(runtime)
    sync_types = sync_workflow_types(bundle.workflow_catalog)
    resolver = await build_presentation_resolver(
        runtime,
        needs_connection_lookup=needs_sync_lookup_for_workflows(
            (summary,),
            sync_workflow_types_set=sync_types,
        ),
    )
    pres = resolver.resolve_run(summary)
    pipeline_ctx = (
        await GetWorkflowPipelineContextUseCase(
            platform_ops_store=runtime.platform_ops_store,
            enricher=runtime.module_extensions.workflow_pipeline_enricher,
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
