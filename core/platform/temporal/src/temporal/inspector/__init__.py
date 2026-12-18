"""Domain-agnostic, injection-safe Temporal Workflow & Schedule inspector for Operations UIs."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta

from temporalio.api.history.v1 import HistoryEvent
from temporalio.client import Client
from temporalio.service import RPCError

from seedwork import DomainError, Result
from temporal.inspector._models import (
    WorkflowExecutionDetail,
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowSchedulePage,
    WorkflowScheduleSummary,
    WorkflowTimelineStep,
    WorkflowTimelineStepKind,
    WorkflowTimelineStepStatus,
    duration_ms,
    map_sdk_status,
)
from temporal.inspector._schedules import list_schedules_page, mutate_schedule_action
from temporal.inspector._timeline import (
    extract_timeline_steps,
    map_execution_summary,
)
from temporal.inspector._validation import (
    _map_temporal_error,
    build_visibility_query,
    decode_next_page_token,
    encode_next_page_token,
    normalize_optional_run_id,
    validate_non_empty_id,
)

__all__ = [
    "TemporalWorkflowInspector",
    "WorkflowExecutionDetail",
    "WorkflowExecutionPage",
    "WorkflowExecutionStatus",
    "WorkflowExecutionSummary",
    "WorkflowSchedulePage",
    "WorkflowScheduleSummary",
    "WorkflowTimelineStep",
    "WorkflowTimelineStepKind",
    "WorkflowTimelineStepStatus",
    "_map_temporal_error",
    "build_visibility_query",
    "decode_next_page_token",
    "encode_next_page_token",
]

_MAX_PAGE_SIZE = 100
_DEFAULT_PAGE_SIZE = 25
_DEFAULT_MAX_HISTORY_EVENTS = 500
_DEFAULT_RPC_TIMEOUT = timedelta(seconds=10)


class TemporalWorkflowInspector:
    """Bounded, injection-safe read/control facade over ``temporalio.client.Client``."""

    def __init__(
        self,
        *,
        rpc_timeout: timedelta = _DEFAULT_RPC_TIMEOUT,
        max_history_events: int = _DEFAULT_MAX_HISTORY_EVENTS,
    ) -> None:
        self._rpc_timeout = rpc_timeout
        self._max_history_events = max(50, max_history_events)

    async def list_workflows(
        self,
        client: Client,
        *,
        status: WorkflowExecutionStatus | None = None,
        workflow_type: str | None = None,
        workflow_types: Sequence[str] | None = None,
        task_queue: str | None = None,
        workflow_id_prefix: str | None = None,
        extra_query: str | None = None,
        page_size: int = _DEFAULT_PAGE_SIZE,
        next_page_token: str | None = None,
    ) -> Result[WorkflowExecutionPage, DomainError]:
        query_res = build_visibility_query(
            status=status,
            workflow_type=workflow_type,
            workflow_types=workflow_types,
            task_queue=task_queue,
            workflow_id_prefix=workflow_id_prefix,
        )
        if query_res.is_err:
            return Result.fail(query_res.unwrap_err())
        token_res = decode_next_page_token(next_page_token)
        if token_res.is_err:
            return Result.fail(token_res.unwrap_err())

        clamped_size = max(1, min(page_size, _MAX_PAGE_SIZE))
        base_query = query_res.unwrap().strip()
        extra = extra_query.strip() if isinstance(extra_query, str) and extra_query.strip() else ""
        if extra and base_query:
            query_str: str | None = f"({extra}) AND ({base_query})"
        elif extra:
            query_str = extra
        else:
            query_str = base_query or None
        try:
            iterator = client.list_workflows(
                query=query_str,
                page_size=clamped_size,
                next_page_token=token_res.unwrap(),
                rpc_timeout=self._rpc_timeout,
            )
            await iterator.fetch_next_page(page_size=clamped_size)
        except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
            return Result.fail(
                _map_temporal_error(
                    exc,
                    operation="list_workflows",
                    resource_id="visibility",
                    not_found_code="WORKFLOW_NOT_FOUND",
                    not_found_message="Temporal namespace was not found.",
                    fallback_code="TEMPORAL_UNAVAILABLE",
                    fallback_message="Unable to list workflow executions from Temporal Server.",
                )
            )

        items = [map_execution_summary(wf) for wf in iterator.current_page or ()]
        return Result.ok(
            WorkflowExecutionPage(
                items=tuple(items),
                next_page_token=encode_next_page_token(iterator.next_page_token),
            )
        )

    async def get_workflow_detail(
        self,
        client: Client,
        *,
        workflow_id: str,
        run_id: str | None = None,
    ) -> Result[WorkflowExecutionDetail, DomainError]:
        id_res = validate_non_empty_id("workflow_id", workflow_id, code="INVALID_WORKFLOW_ID")
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        run_res = normalize_optional_run_id(run_id)
        if run_res.is_err:
            return Result.fail(run_res.unwrap_err())
        cleaned_id = id_res.unwrap()
        handle = client.get_workflow_handle(cleaned_id, run_id=run_res.unwrap())
        try:
            desc = await handle.describe(rpc_timeout=self._rpc_timeout)
            raw_events: list[HistoryEvent] = []
            truncated = False
            async for evt in handle.fetch_history_events(
                page_size=min(250, self._max_history_events + 1),
                rpc_timeout=self._rpc_timeout,
            ):
                if len(raw_events) >= self._max_history_events:
                    truncated = True
                    break
                raw_events.append(evt)
        except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
            return Result.fail(
                _map_temporal_error(
                    exc,
                    operation="get_workflow_detail",
                    resource_id=cleaned_id,
                    not_found_code="WORKFLOW_NOT_FOUND",
                    not_found_message=f"Workflow execution '{cleaned_id}' was not found.",
                    fallback_code="TEMPORAL_UNAVAILABLE",
                    fallback_message="Unable to fetch workflow detail from Temporal Server.",
                )
            )

        summary = WorkflowExecutionSummary(
            workflow_id=desc.id,
            run_id=desc.run_id,
            workflow_type=desc.workflow_type,
            status=map_sdk_status(desc.status),
            task_queue=desc.task_queue,
            start_time_utc=desc.start_time,
            close_time_utc=desc.close_time,
            execution_duration_ms=duration_ms(desc.start_time, desc.close_time),
            history_length=desc.history_length,
        )
        steps = self._extract_timeline_steps(raw_events, fallback_workflow_type=desc.workflow_type)
        return Result.ok(
            WorkflowExecutionDetail(
                summary=summary,
                steps=steps,
                history_truncated=truncated,
                total_history_length=max(desc.history_length, len(raw_events)),
            )
        )

    def _extract_timeline_steps(
        self,
        raw_events: Sequence[HistoryEvent],
        *,
        fallback_workflow_type: str,
    ) -> tuple[WorkflowTimelineStep, ...]:
        return extract_timeline_steps(raw_events, fallback_workflow_type=fallback_workflow_type)

    async def cancel_workflow(
        self,
        client: Client,
        *,
        workflow_id: str,
        reason: str = "",
        run_id: str | None = None,
    ) -> Result[None, DomainError]:
        id_res = validate_non_empty_id("workflow_id", workflow_id, code="INVALID_WORKFLOW_ID")
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        run_res = normalize_optional_run_id(run_id)
        if run_res.is_err:
            return Result.fail(run_res.unwrap_err())
        cleaned_id = id_res.unwrap()
        handle = client.get_workflow_handle(cleaned_id, run_id=run_res.unwrap())
        try:
            await handle.cancel(reason=reason.strip(), rpc_timeout=self._rpc_timeout)
        except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
            return Result.fail(
                _map_temporal_error(
                    exc,
                    operation="cancel_workflow",
                    resource_id=cleaned_id,
                    not_found_code="WORKFLOW_NOT_FOUND",
                    not_found_message=f"Workflow execution '{cleaned_id}' was not found.",
                    fallback_code="TEMPORAL_CANCEL_FAILED",
                    fallback_message=f"Failed to cancel workflow '{cleaned_id}'.",
                )
            )
        return Result.ok(None)

    async def terminate_workflow(
        self,
        client: Client,
        *,
        workflow_id: str,
        reason: str,
        run_id: str | None = None,
    ) -> Result[None, DomainError]:
        id_res = validate_non_empty_id("workflow_id", workflow_id, code="INVALID_WORKFLOW_ID")
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        run_res = normalize_optional_run_id(run_id)
        if run_res.is_err:
            return Result.fail(run_res.unwrap_err())
        cleaned_id = id_res.unwrap()
        handle = client.get_workflow_handle(cleaned_id, run_id=run_res.unwrap())
        try:
            await handle.terminate(reason=reason.strip(), rpc_timeout=self._rpc_timeout)
        except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
            return Result.fail(
                _map_temporal_error(
                    exc,
                    operation="terminate_workflow",
                    resource_id=cleaned_id,
                    not_found_code="WORKFLOW_NOT_FOUND",
                    not_found_message=f"Workflow execution '{cleaned_id}' was not found.",
                    fallback_code="TEMPORAL_TERMINATE_FAILED",
                    fallback_message=f"Failed to terminate workflow '{cleaned_id}'.",
                )
            )
        return Result.ok(None)

    async def list_schedules(
        self,
        client: Client,
        *,
        query: str | None = None,
        page_size: int = _DEFAULT_PAGE_SIZE,
        next_page_token: str | None = None,
    ) -> Result[WorkflowSchedulePage, DomainError]:
        return await list_schedules_page(
            client,
            query=query,
            page_size=page_size,
            max_page_size=_MAX_PAGE_SIZE,
            next_page_token=next_page_token,
            rpc_timeout=self._rpc_timeout,
        )

    async def pause_schedule(
        self, client: Client, *, schedule_id: str, note: str
    ) -> Result[None, DomainError]:
        return await mutate_schedule_action(
            client,
            schedule_id=schedule_id,
            action="pause",
            note=note,
            rpc_timeout=self._rpc_timeout,
        )

    async def unpause_schedule(
        self, client: Client, *, schedule_id: str, note: str
    ) -> Result[None, DomainError]:
        return await mutate_schedule_action(
            client,
            schedule_id=schedule_id,
            action="unpause",
            note=note,
            rpc_timeout=self._rpc_timeout,
        )

    async def trigger_schedule(
        self, client: Client, *, schedule_id: str
    ) -> Result[None, DomainError]:
        return await mutate_schedule_action(
            client,
            schedule_id=schedule_id,
            action="trigger",
            rpc_timeout=self._rpc_timeout,
        )
