"""Internal Temporal workflow/schedule query and operator control helpers."""

from __future__ import annotations

from collections.abc import Sequence

import structlog
from temporalio.service import RPCError, RPCStatusCode

from api.adapters._temporal_ops_support import TemporalOpsRuntime
from security import scrub_string_value
from seedwork import DomainError, JsonValue, Result, TransientError, ValidationError
from temporal import (
    TemporalWorkflowInspector,
    WorkflowExecutionDetail,
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowSchedulePage,
)

logger = structlog.get_logger(__name__)


async def query_workflow_state(
    runtime: TemporalOpsRuntime,
    *,
    workflow_id: str,
    query_name: str,
) -> Result[JsonValue | None, DomainError]:
    """Execute a generic Temporal @workflow.query returning a JSON-serializable value."""
    cleaned_wf_id = workflow_id.strip()
    cleaned_query = query_name.strip()
    if not cleaned_wf_id or not cleaned_query:
        return Result.ok(None)
    owned_res = runtime.assert_owned_id(cleaned_wf_id)
    if owned_res.is_err:
        return Result.fail(owned_res.unwrap_err())
    cleaned_wf_id = owned_res.unwrap()

    client_res = await runtime.ensure_client()
    if client_res.is_err:
        return Result.fail(client_res.unwrap_err())
    client = client_res.unwrap()

    try:
        handle = client.get_workflow_handle(cleaned_wf_id)
        raw_result: JsonValue | None = await handle.query(cleaned_query)
    except RPCError as exc:
        if exc.status is RPCStatusCode.NOT_FOUND:
            return Result.ok(None)
        if exc.status in (RPCStatusCode.INVALID_ARGUMENT, RPCStatusCode.FAILED_PRECONDITION):
            logger.error(
                "temporal_workflow_query_rejected",
                workflow_id=cleaned_wf_id,
                query_name=cleaned_query,
                rpc_status=exc.status.name,
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                ValidationError(
                    code="TEMPORAL_QUERY_REJECTED",
                    message=(
                        f"Temporal rejected query '{cleaned_query}' on workflow "
                        f"'{cleaned_wf_id}' ({exc.status.name})."
                    ),
                    remediation_hint="Verify the workflow query name and execution state.",
                )
            )
        await runtime.reset_client()
        logger.exception(
            "temporal_workflow_query_failed",
            workflow_id=cleaned_wf_id,
            query_name=cleaned_query,
            rpc_status=exc.status.name,
            error=scrub_string_value(str(exc)),
        )
        return Result.fail(
            TransientError(
                code="TEMPORAL_UNAVAILABLE",
                message=f"Failed to query Temporal workflow '{cleaned_wf_id}'.",
                remediation_hint="Verify Temporal Server connectivity and workflow status.",
            )
        )
    except (TimeoutError, OSError, RuntimeError) as exc:
        await runtime.reset_client()
        logger.exception(
            "temporal_workflow_query_error",
            workflow_id=cleaned_wf_id,
            query_name=cleaned_query,
            error=scrub_string_value(str(exc)),
        )
        return Result.fail(
            TransientError(
                code="TEMPORAL_UNAVAILABLE",
                message=f"Temporal Server unreachable querying '{cleaned_wf_id}'.",
                remediation_hint="Verify Temporal Server connectivity and retry.",
            )
        )

    return Result.ok(raw_result)


async def list_workflows_page(
    runtime: TemporalOpsRuntime,
    inspector: TemporalWorkflowInspector,
    *,
    status: WorkflowExecutionStatus | None = None,
    workflow_type: str | None = None,
    workflow_types: Sequence[str] | None = None,
    task_queue: str | None = None,
    workflow_id_prefix: str | None = None,
    page_size: int = 25,
    next_page_token: str | None = None,
) -> Result[WorkflowExecutionPage, DomainError]:
    vis_res = runtime.visibility_query()
    if vis_res.is_err:
        return Result.fail(vis_res.unwrap_err())
    effective_prefix = workflow_id_prefix
    if workflow_id_prefix is not None and workflow_id_prefix.strip():
        pref_res = runtime.scope_workflow_id(workflow_id_prefix.strip())
        if pref_res.is_err:
            return Result.fail(pref_res.unwrap_err())
        effective_prefix = pref_res.unwrap()
    client_res = await runtime.ensure_client()
    if client_res.is_err:
        return Result.fail(client_res.unwrap_err())
    res = await inspector.list_workflows(
        client_res.unwrap(),
        status=status,
        workflow_type=workflow_type,
        workflow_types=workflow_types,
        task_queue=task_queue,
        workflow_id_prefix=effective_prefix,
        extra_query=vis_res.unwrap(),
        page_size=page_size,
        next_page_token=next_page_token,
    )
    return await runtime.invalidate_client_if_transient(res)


async def get_workflow_detail_scoped(
    runtime: TemporalOpsRuntime,
    inspector: TemporalWorkflowInspector,
    *,
    workflow_id: str,
    run_id: str | None = None,
) -> Result[WorkflowExecutionDetail, DomainError]:
    owned_res = runtime.assert_owned_id(workflow_id)
    if owned_res.is_err:
        return Result.fail(owned_res.unwrap_err())
    client_res = await runtime.ensure_client()
    if client_res.is_err:
        return Result.fail(client_res.unwrap_err())
    res = await inspector.get_workflow_detail(
        client_res.unwrap(),
        workflow_id=owned_res.unwrap(),
        run_id=run_id,
    )
    return await runtime.invalidate_client_if_transient(res)


async def cancel_workflow_scoped(
    runtime: TemporalOpsRuntime,
    inspector: TemporalWorkflowInspector,
    *,
    workflow_id: str,
    reason: str = "",
    run_id: str | None = None,
) -> Result[None, DomainError]:
    owned_res = runtime.assert_owned_id(workflow_id)
    if owned_res.is_err:
        return Result.fail(owned_res.unwrap_err())
    client_res = await runtime.ensure_client()
    if client_res.is_err:
        return Result.fail(client_res.unwrap_err())
    res = await inspector.cancel_workflow(
        client_res.unwrap(),
        workflow_id=owned_res.unwrap(),
        reason=reason,
        run_id=run_id,
    )
    return await runtime.invalidate_client_if_transient(res)


async def terminate_workflow_scoped(
    runtime: TemporalOpsRuntime,
    inspector: TemporalWorkflowInspector,
    *,
    workflow_id: str,
    reason: str,
    run_id: str | None = None,
) -> Result[None, DomainError]:
    owned_res = runtime.assert_owned_id(workflow_id)
    if owned_res.is_err:
        return Result.fail(owned_res.unwrap_err())
    client_res = await runtime.ensure_client()
    if client_res.is_err:
        return Result.fail(client_res.unwrap_err())
    res = await inspector.terminate_workflow(
        client_res.unwrap(),
        workflow_id=owned_res.unwrap(),
        reason=reason,
        run_id=run_id,
    )
    return await runtime.invalidate_client_if_transient(res)


async def list_schedules_page(
    runtime: TemporalOpsRuntime,
    inspector: TemporalWorkflowInspector,
    *,
    page_size: int = 25,
    next_page_token: str | None = None,
) -> Result[WorkflowSchedulePage, DomainError]:
    vis_res = runtime.visibility_query()
    if vis_res.is_err:
        return Result.fail(vis_res.unwrap_err())
    client_res = await runtime.ensure_client()
    if client_res.is_err:
        return Result.fail(client_res.unwrap_err())
    res = await inspector.list_schedules(
        client_res.unwrap(),
        query=vis_res.unwrap(),
        page_size=page_size,
        next_page_token=next_page_token,
    )
    return await runtime.invalidate_client_if_transient(res)


async def control_schedule_scoped(
    runtime: TemporalOpsRuntime,
    inspector: TemporalWorkflowInspector,
    *,
    schedule_id: str,
    action: str,
    note: str = "",
) -> Result[None, DomainError]:
    owned_res = runtime.assert_owned_id(schedule_id)
    if owned_res.is_err:
        return Result.fail(owned_res.unwrap_err())
    client_res = await runtime.ensure_client()
    if client_res.is_err:
        return Result.fail(client_res.unwrap_err())
    client = client_res.unwrap()
    target_id = owned_res.unwrap()
    if action == "pause":
        res = await inspector.pause_schedule(client, schedule_id=target_id, note=note)
    elif action == "unpause":
        res = await inspector.unpause_schedule(client, schedule_id=target_id, note=note)
    else:
        res = await inspector.trigger_schedule(client, schedule_id=target_id)
    return await runtime.invalidate_client_if_transient(res)
