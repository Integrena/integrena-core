"""Domain-agnostic, injection-safe Temporal Workflow & Schedule inspector for Operations UIs."""

from __future__ import annotations

import base64
import binascii
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

import structlog
from temporalio.api.enums.v1 import EventType
from temporalio.api.history.v1 import HistoryEvent
from temporalio.client import Client, ScheduleListActionStartWorkflow
from temporalio.client import WorkflowExecutionStatus as SdkWorkflowExecutionStatus
from temporalio.service import RPCError, RPCStatusCode

from security import scrub_string_value
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
)

logger = structlog.get_logger(__name__)

_SAFE_VISIBILITY_IDENT_RE = re.compile(r"^[A-Za-z0-9_.\-:/]{1,128}$")
_SAFE_PAGE_TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{1,4096}={0,2}$")
_SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_\-]{1,128}$")
_MAX_PAGE_SIZE = 100
_DEFAULT_PAGE_SIZE = 25
_MAX_PAGE_TOKEN_BYTES = 4096
_MAX_DECODED_PAGE_TOKEN_BYTES = 3072
_DEFAULT_MAX_HISTORY_EVENTS = 500
_DEFAULT_RPC_TIMEOUT = timedelta(seconds=10)


class WorkflowExecutionStatus(StrEnum):
    """Canonical workflow execution states surfaced to Operations Cockpit UIs."""

    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELED = "CANCELED"
    TERMINATED = "TERMINATED"
    CONTINUED_AS_NEW = "CONTINUED_AS_NEW"
    TIMED_OUT = "TIMED_OUT"
    UNKNOWN = "UNKNOWN"


class WorkflowTimelineStepKind(StrEnum):
    """Typed kind of a summarized Temporal workflow timeline step."""

    WORKFLOW = "WORKFLOW"
    ACTIVITY = "ACTIVITY"
    TIMER = "TIMER"
    SIGNAL = "SIGNAL"
    CHILD_WORKFLOW = "CHILD_WORKFLOW"


class WorkflowTimelineStepStatus(StrEnum):
    """Typed lifecycle status of a summarized Temporal workflow timeline step."""

    STARTED = "STARTED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    TIMED_OUT = "TIMED_OUT"
    CANCELED = "CANCELED"
    TERMINATED = "TERMINATED"


_VISIBILITY_STATUS_MAP: dict[WorkflowExecutionStatus, str] = {
    WorkflowExecutionStatus.RUNNING: "Running",
    WorkflowExecutionStatus.COMPLETED: "Completed",
    WorkflowExecutionStatus.FAILED: "Failed",
    WorkflowExecutionStatus.CANCELED: "Canceled",
    WorkflowExecutionStatus.TERMINATED: "Terminated",
    WorkflowExecutionStatus.CONTINUED_AS_NEW: "ContinuedAsNew",
    WorkflowExecutionStatus.TIMED_OUT: "TimedOut",
}

_SDK_STATUS_MAP: dict[SdkWorkflowExecutionStatus, WorkflowExecutionStatus] = {
    SdkWorkflowExecutionStatus.RUNNING: WorkflowExecutionStatus.RUNNING,
    SdkWorkflowExecutionStatus.COMPLETED: WorkflowExecutionStatus.COMPLETED,
    SdkWorkflowExecutionStatus.FAILED: WorkflowExecutionStatus.FAILED,
    SdkWorkflowExecutionStatus.CANCELED: WorkflowExecutionStatus.CANCELED,
    SdkWorkflowExecutionStatus.TERMINATED: WorkflowExecutionStatus.TERMINATED,
    SdkWorkflowExecutionStatus.CONTINUED_AS_NEW: WorkflowExecutionStatus.CONTINUED_AS_NEW,
    SdkWorkflowExecutionStatus.TIMED_OUT: WorkflowExecutionStatus.TIMED_OUT,
}


def _map_sdk_status(status: SdkWorkflowExecutionStatus | None) -> WorkflowExecutionStatus:
    if status is None:
        return WorkflowExecutionStatus.UNKNOWN
    return _SDK_STATUS_MAP.get(status, WorkflowExecutionStatus.UNKNOWN)


def _validate_visibility_token(field_name: str, value: str) -> Result[str, DomainError]:
    cleaned = value.strip()
    if not _SAFE_VISIBILITY_IDENT_RE.match(cleaned):
        return Result.fail(
            ValidationError(
                code="INVALID_WORKFLOW_FILTER",
                message=(
                    f"Filter '{field_name}' contains unsupported characters or exceeds 128 chars."
                ),
                remediation_hint="Use only letters, digits, '.', '_', '-', ':', or '/'.",
            )
        )
    return Result.ok(cleaned)


def build_visibility_query(
    *,
    status: WorkflowExecutionStatus | None = None,
    workflow_type: str | None = None,
    workflow_types: Sequence[str] | None = None,
    task_queue: str | None = None,
    workflow_id_prefix: str | None = None,
) -> Result[str, DomainError]:
    """Build a strictly allow-listed Temporal Visibility query string (zero SQL injection)."""
    clauses: list[str] = []
    if status is not None:
        vis_status = _VISIBILITY_STATUS_MAP.get(status)
        if vis_status is None:
            return Result.fail(
                ValidationError(
                    code="INVALID_WORKFLOW_STATUS",
                    message=f"Unsupported workflow status '{status.value}'.",
                )
            )
        clauses.append(f"ExecutionStatus = '{vis_status}'")

    if workflow_type is not None and workflow_type.strip():
        wf_res = _validate_visibility_token("workflow_type", workflow_type)
        if wf_res.is_err:
            return Result.fail(wf_res.unwrap_err())
        clauses.append(f"WorkflowType = '{wf_res.unwrap()}'")
    elif workflow_types is not None:
        validated_types: list[str] = []
        seen_types: set[str] = set()
        for raw_wf_type in workflow_types:
            if not raw_wf_type.strip():
                continue
            wf_res = _validate_visibility_token("workflow_types", raw_wf_type)
            if wf_res.is_err:
                return Result.fail(wf_res.unwrap_err())
            token = wf_res.unwrap()
            if token not in seen_types:
                seen_types.add(token)
                validated_types.append(token)
        if not validated_types or len(validated_types) > 50:
            return Result.fail(
                ValidationError(
                    code="INVALID_WORKFLOW_FILTER",
                    message="workflow_types must contain between 1 and 50 non-blank workflow type names.",
                    remediation_hint="Supply one or more valid Temporal workflow type identifiers.",
                )
            )
        if len(validated_types) == 1:
            clauses.append(f"WorkflowType = '{validated_types[0]}'")
        else:
            joined = ", ".join(f"'{t}'" for t in validated_types)
            clauses.append(f"WorkflowType IN ({joined})")

    if task_queue is not None and task_queue.strip():
        tq_res = _validate_visibility_token("task_queue", task_queue)
        if tq_res.is_err:
            return Result.fail(tq_res.unwrap_err())
        clauses.append(f"TaskQueue = '{tq_res.unwrap()}'")

    if workflow_id_prefix is not None and workflow_id_prefix.strip():
        id_res = _validate_visibility_token("workflow_id_prefix", workflow_id_prefix)
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        clauses.append(f"WorkflowId STARTS_WITH '{id_res.unwrap()}'")

    return Result.ok(" AND ".join(clauses))


def decode_next_page_token(raw_token: str | None) -> Result[bytes | None, DomainError]:
    """Decode and strictly validate an opaque base64url pagination cursor."""
    if raw_token is None or not raw_token.strip():
        return Result.ok(None)
    cleaned = raw_token.strip()
    if len(cleaned) > _MAX_PAGE_TOKEN_BYTES or not _SAFE_PAGE_TOKEN_RE.match(cleaned):
        return Result.fail(
            ValidationError(
                code="INVALID_PAGE_TOKEN",
                message="Pagination cursor is not valid base64url.",
            )
        )
    unpadded = cleaned.rstrip("=")
    if len(unpadded) % 4 == 1:
        return Result.fail(
            ValidationError(
                code="INVALID_PAGE_TOKEN",
                message="Pagination cursor has invalid base64url length.",
            )
        )
    padding = "=" * ((4 - len(unpadded) % 4) % 4)
    try:
        decoded = base64.urlsafe_b64decode(unpadded + padding)
    except (binascii.Error, ValueError):
        return Result.fail(
            ValidationError(
                code="INVALID_PAGE_TOKEN",
                message="Pagination cursor is not valid base64url.",
            )
        )
    if len(decoded) > _MAX_DECODED_PAGE_TOKEN_BYTES:
        return Result.fail(
            ValidationError(
                code="INVALID_PAGE_TOKEN",
                message="Decoded pagination cursor exceeds maximum allowed size.",
            )
        )
    return Result.ok(decoded if decoded else None)


def _validate_non_empty_id(field_name: str, value: str, *, code: str) -> Result[str, DomainError]:
    cleaned = value.strip()
    if not cleaned or len(cleaned) > 512:
        return Result.fail(
            ValidationError(
                code=code,
                message=f"{field_name} must be non-empty and at most 512 characters.",
            )
        )
    return Result.ok(cleaned)


def _normalize_optional_run_id(run_id: str | None) -> Result[str | None, DomainError]:
    if run_id is None:
        return Result.ok(None)
    cleaned = run_id.strip()
    if not cleaned or not _SAFE_RUN_ID_RE.match(cleaned):
        return Result.fail(
            ValidationError(
                code="INVALID_RUN_ID",
                message="run_id must be a valid non-empty identifier.",
            )
        )
    return Result.ok(cleaned)


def _map_temporal_error(
    exc: BaseException,
    *,
    operation: str,
    resource_id: str,
    not_found_code: str,
    not_found_message: str,
    fallback_code: str,
    fallback_message: str,
) -> DomainError:
    """Map Temporal RPC and transport failures to structured DomainErrors without leaking gRPC internals."""
    if isinstance(exc, RPCError):
        if exc.status is RPCStatusCode.NOT_FOUND:
            return NotFoundError(code=not_found_code, message=not_found_message)
        if exc.status is RPCStatusCode.INVALID_ARGUMENT:
            return ValidationError(
                code="TEMPORAL_INVALID_ARGUMENT",
                message=f"Temporal rejected arguments for {operation} on '{resource_id}'.",
            )
        if exc.status in (RPCStatusCode.FAILED_PRECONDITION, RPCStatusCode.ALREADY_EXISTS):
            return ConflictError(
                code="TEMPORAL_STATE_CONFLICT",
                message=(
                    f"Cannot execute {operation} on '{resource_id}' in its current Temporal state."
                ),
            )
    logger.exception(
        "temporal_inspector_operation_failed",
        operation=operation,
        resource_id=resource_id,
        error=scrub_string_value(str(exc)),
    )
    return TransientError(
        code=fallback_code,
        message=fallback_message,
        remediation_hint="Verify Temporal Server connectivity and retry.",
    )


def encode_next_page_token(raw_bytes: bytes | None) -> str | None:
    if not raw_bytes:
        return None
    return base64.urlsafe_b64encode(raw_bytes).decode("ascii").rstrip("=")


@dataclass(frozen=True)
class WorkflowExecutionSummary:
    """Compact summary row for the native /workflows Operations Cockpit table."""

    workflow_id: str
    run_id: str
    workflow_type: str
    status: WorkflowExecutionStatus
    task_queue: str
    start_time_utc: datetime | None
    close_time_utc: datetime | None
    execution_duration_ms: int | None
    history_length: int


@dataclass(frozen=True)
class WorkflowExecutionPage:
    """Paginated workflow execution listing."""

    items: tuple[WorkflowExecutionSummary, ...]
    next_page_token: str | None


@dataclass(frozen=True)
class WorkflowTimelineStep:
    """Human-readable step in a workflow's execution timeline (zero raw protobuf exposure)."""

    event_id: int
    step_kind: WorkflowTimelineStepKind
    name: str
    status: WorkflowTimelineStepStatus
    attempt: int
    timestamp_utc: datetime | None
    duration_ms: int | None
    error_message: str | None = None


@dataclass(frozen=True)
class WorkflowExecutionDetail:
    """Detailed execution metadata plus bounded chronological timeline."""

    summary: WorkflowExecutionSummary
    steps: tuple[WorkflowTimelineStep, ...]
    history_truncated: bool
    total_history_length: int


@dataclass(frozen=True)
class WorkflowScheduleSummary:
    """Compact summary row for a Temporal Schedule in the native /workflows Schedules tab."""

    schedule_id: str
    workflow_type: str
    paused: bool
    notes: str | None
    cadence_label: str
    next_action_utc: datetime | None
    recent_action_count: int


@dataclass(frozen=True)
class WorkflowSchedulePage:
    """Paginated Temporal Schedule listing."""

    items: tuple[WorkflowScheduleSummary, ...]
    next_page_token: str | None


def _duration_ms(start: datetime | None, end: datetime | None) -> int | None:
    if start is None or end is None:
        return None
    delta = (end - start).total_seconds() * 1000.0
    return max(0, int(delta))


def _event_timestamp_utc(evt: HistoryEvent) -> datetime | None:
    if not evt.HasField("event_time"):
        return None
    return evt.event_time.ToDatetime(tzinfo=UTC)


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
        query_str = query_res.unwrap() or None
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

        items: list[WorkflowExecutionSummary] = []
        for wf in iterator.current_page or ():
            items.append(
                WorkflowExecutionSummary(
                    workflow_id=wf.id,
                    run_id=wf.run_id,
                    workflow_type=wf.workflow_type,
                    status=_map_sdk_status(wf.status),
                    task_queue=wf.task_queue,
                    start_time_utc=wf.start_time,
                    close_time_utc=wf.close_time,
                    execution_duration_ms=_duration_ms(wf.start_time, wf.close_time),
                    history_length=wf.history_length,
                )
            )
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
        id_res = _validate_non_empty_id("workflow_id", workflow_id, code="INVALID_WORKFLOW_ID")
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        run_res = _normalize_optional_run_id(run_id)
        if run_res.is_err:
            return Result.fail(run_res.unwrap_err())
        cleaned_id = id_res.unwrap()
        cleaned_run_id = run_res.unwrap()
        handle = client.get_workflow_handle(cleaned_id, run_id=cleaned_run_id)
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
            status=_map_sdk_status(desc.status),
            task_queue=desc.task_queue,
            start_time_utc=desc.start_time,
            close_time_utc=desc.close_time,
            execution_duration_ms=_duration_ms(desc.start_time, desc.close_time),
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
        """Translate bounded Temporal HistoryEvents into human-readable operational timeline steps."""
        activity_names: dict[int, str] = {}
        activity_started_at: dict[int, datetime | None] = {}
        activity_attempts: dict[int, int] = {}
        steps: list[WorkflowTimelineStep] = []

        for evt in raw_events:
            event_id = int(evt.event_id)
            event_type = evt.event_type
            ts = _event_timestamp_utc(evt)

            if event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED:
                attrs = evt.workflow_execution_started_event_attributes
                wf_name = attrs.workflow_type.name or fallback_workflow_type
                steps.append(
                    WorkflowTimelineStep(
                        event_id=event_id,
                        step_kind=WorkflowTimelineStepKind.WORKFLOW,
                        name=wf_name,
                        status=WorkflowTimelineStepStatus.STARTED,
                        attempt=1,
                        timestamp_utc=ts,
                        duration_ms=None,
                    )
                )
            elif event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
                sched_attrs = evt.activity_task_scheduled_event_attributes
                act_name = sched_attrs.activity_type.name or "activity"
                activity_names[event_id] = act_name
                activity_started_at[event_id] = ts
                activity_attempts[event_id] = 1
            elif event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED:
                start_attrs = evt.activity_task_started_event_attributes
                sched_id = int(start_attrs.scheduled_event_id)
                activity_started_at[sched_id] = ts
                activity_attempts[sched_id] = max(1, int(start_attrs.attempt))
            elif event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
                sched_id = int(evt.activity_task_completed_event_attributes.scheduled_event_id)
                steps.append(
                    WorkflowTimelineStep(
                        event_id=event_id,
                        step_kind=WorkflowTimelineStepKind.ACTIVITY,
                        name=activity_names.get(sched_id, f"activity#{sched_id}"),
                        status=WorkflowTimelineStepStatus.COMPLETED,
                        attempt=activity_attempts.get(sched_id, 1),
                        timestamp_utc=ts,
                        duration_ms=_duration_ms(activity_started_at.get(sched_id), ts),
                    )
                )
            elif event_type in (
                EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED,
                EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
            ):
                err_msg: str | None = None
                if event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED:
                    fail_attrs = evt.activity_task_failed_event_attributes
                    sched_id = int(fail_attrs.scheduled_event_id)
                    if fail_attrs.failure.message:
                        err_msg = scrub_string_value(fail_attrs.failure.message)[:300]
                else:
                    to_attrs = evt.activity_task_timed_out_event_attributes
                    sched_id = int(to_attrs.scheduled_event_id)
                    err_msg = "Activity timed out before completion."
                steps.append(
                    WorkflowTimelineStep(
                        event_id=event_id,
                        step_kind=WorkflowTimelineStepKind.ACTIVITY,
                        name=activity_names.get(sched_id, f"activity#{sched_id}"),
                        status=(
                            WorkflowTimelineStepStatus.FAILED
                            if event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED
                            else WorkflowTimelineStepStatus.TIMED_OUT
                        ),
                        attempt=activity_attempts.get(sched_id, 1),
                        timestamp_utc=ts,
                        duration_ms=_duration_ms(activity_started_at.get(sched_id), ts),
                        error_message=err_msg,
                    )
                )
            elif event_type == EventType.EVENT_TYPE_TIMER_STARTED:
                steps.append(
                    WorkflowTimelineStep(
                        event_id=event_id,
                        step_kind=WorkflowTimelineStepKind.TIMER,
                        name="Durable Timer",
                        status=WorkflowTimelineStepStatus.STARTED,
                        attempt=1,
                        timestamp_utc=ts,
                        duration_ms=None,
                    )
                )
            elif event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED:
                steps.append(
                    WorkflowTimelineStep(
                        event_id=event_id,
                        step_kind=WorkflowTimelineStepKind.WORKFLOW,
                        name=fallback_workflow_type,
                        status=WorkflowTimelineStepStatus.COMPLETED,
                        attempt=1,
                        timestamp_utc=ts,
                        duration_ms=None,
                    )
                )
            elif event_type in (
                EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
                EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED,
                EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
                EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT,
            ):
                err_msg = None
                step_status = WorkflowTimelineStepStatus.FAILED
                if event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED:
                    step_status = WorkflowTimelineStepStatus.CANCELED
                elif event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED:
                    step_status = WorkflowTimelineStepStatus.TERMINATED
                    term_reason = evt.workflow_execution_terminated_event_attributes.reason
                    if term_reason:
                        err_msg = scrub_string_value(term_reason)[:300]
                elif event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT:
                    step_status = WorkflowTimelineStepStatus.TIMED_OUT
                else:
                    wf_fail = evt.workflow_execution_failed_event_attributes.failure
                    if wf_fail.message:
                        err_msg = scrub_string_value(wf_fail.message)[:300]
                steps.append(
                    WorkflowTimelineStep(
                        event_id=event_id,
                        step_kind=WorkflowTimelineStepKind.WORKFLOW,
                        name=fallback_workflow_type,
                        status=step_status,
                        attempt=1,
                        timestamp_utc=ts,
                        duration_ms=None,
                        error_message=err_msg,
                    )
                )

        return tuple(steps)

    async def cancel_workflow(
        self,
        client: Client,
        *,
        workflow_id: str,
        reason: str = "",
        run_id: str | None = None,
    ) -> Result[None, DomainError]:
        id_res = _validate_non_empty_id("workflow_id", workflow_id, code="INVALID_WORKFLOW_ID")
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        run_res = _normalize_optional_run_id(run_id)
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
        id_res = _validate_non_empty_id("workflow_id", workflow_id, code="INVALID_WORKFLOW_ID")
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        run_res = _normalize_optional_run_id(run_id)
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
        page_size: int = _DEFAULT_PAGE_SIZE,
        next_page_token: str | None = None,
    ) -> Result[WorkflowSchedulePage, DomainError]:
        token_res = decode_next_page_token(next_page_token)
        if token_res.is_err:
            return Result.fail(token_res.unwrap_err())
        clamped_size = max(1, min(page_size, _MAX_PAGE_SIZE))
        try:
            iterator = await client.list_schedules(
                page_size=clamped_size,
                next_page_token=token_res.unwrap(),
                rpc_timeout=self._rpc_timeout,
            )
            await iterator.fetch_next_page(page_size=clamped_size)
        except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
            return Result.fail(
                _map_temporal_error(
                    exc,
                    operation="list_schedules",
                    resource_id="schedules",
                    not_found_code="SCHEDULE_NOT_FOUND",
                    not_found_message="Temporal schedule namespace was not found.",
                    fallback_code="TEMPORAL_UNAVAILABLE",
                    fallback_message="Unable to list schedules from Temporal Server.",
                )
            )

        items: list[WorkflowScheduleSummary] = []
        for entry in iterator.current_page or ():
            sched = entry.schedule
            info = entry.info
            wf_type = "unknown"
            if sched is not None and isinstance(sched.action, ScheduleListActionStartWorkflow):
                wf_type = sched.action.workflow or "unknown"
            paused = (
                bool(sched.state.paused) if sched is not None and sched.state is not None else False
            )
            notes = (
                sched.state.note
                if sched is not None and sched.state is not None and sched.state.note
                else None
            )
            cadence_label = "custom"
            if sched is not None and sched.spec is not None:
                if sched.spec.intervals:
                    every_sec = max(1, int(sched.spec.intervals[0].every.total_seconds()))
                    hours, rem = divmod(every_sec, 3600)
                    mins, secs = divmod(rem, 60)
                    parts: list[str] = []
                    if hours:
                        parts.append(f"{hours}h")
                    if mins:
                        parts.append(f"{mins}m")
                    if secs or not parts:
                        parts.append(f"{secs}s")
                    cadence_label = f"Every {' '.join(parts)}"
                elif sched.spec.cron_expressions:
                    cadence_label = sched.spec.cron_expressions[0]
            next_action = (
                info.next_action_times[0] if info is not None and info.next_action_times else None
            )
            recent_count = len(info.recent_actions) if info is not None else 0
            items.append(
                WorkflowScheduleSummary(
                    schedule_id=entry.id,
                    workflow_type=wf_type,
                    paused=paused,
                    notes=notes,
                    cadence_label=cadence_label,
                    next_action_utc=next_action,
                    recent_action_count=recent_count,
                )
            )
        return Result.ok(
            WorkflowSchedulePage(
                items=tuple(items),
                next_page_token=encode_next_page_token(iterator.next_page_token),
            )
        )

    async def pause_schedule(
        self, client: Client, *, schedule_id: str, note: str
    ) -> Result[None, DomainError]:
        id_res = _validate_non_empty_id("schedule_id", schedule_id, code="INVALID_SCHEDULE_ID")
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        cleaned_id = id_res.unwrap()
        handle = client.get_schedule_handle(cleaned_id)
        try:
            await handle.pause(note=note.strip(), rpc_timeout=self._rpc_timeout)
        except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
            return Result.fail(
                _map_temporal_error(
                    exc,
                    operation="pause_schedule",
                    resource_id=cleaned_id,
                    not_found_code="SCHEDULE_NOT_FOUND",
                    not_found_message=f"Temporal schedule '{cleaned_id}' was not found.",
                    fallback_code="TEMPORAL_SCHEDULE_PAUSE_FAILED",
                    fallback_message=f"Failed to pause schedule '{cleaned_id}'.",
                )
            )
        return Result.ok(None)

    async def unpause_schedule(
        self, client: Client, *, schedule_id: str, note: str
    ) -> Result[None, DomainError]:
        id_res = _validate_non_empty_id("schedule_id", schedule_id, code="INVALID_SCHEDULE_ID")
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        cleaned_id = id_res.unwrap()
        handle = client.get_schedule_handle(cleaned_id)
        try:
            await handle.unpause(note=note.strip(), rpc_timeout=self._rpc_timeout)
        except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
            return Result.fail(
                _map_temporal_error(
                    exc,
                    operation="unpause_schedule",
                    resource_id=cleaned_id,
                    not_found_code="SCHEDULE_NOT_FOUND",
                    not_found_message=f"Temporal schedule '{cleaned_id}' was not found.",
                    fallback_code="TEMPORAL_SCHEDULE_UNPAUSE_FAILED",
                    fallback_message=f"Failed to resume schedule '{cleaned_id}'.",
                )
            )
        return Result.ok(None)

    async def trigger_schedule(
        self, client: Client, *, schedule_id: str
    ) -> Result[None, DomainError]:
        id_res = _validate_non_empty_id("schedule_id", schedule_id, code="INVALID_SCHEDULE_ID")
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        cleaned_id = id_res.unwrap()
        handle = client.get_schedule_handle(cleaned_id)
        try:
            await handle.trigger(rpc_timeout=self._rpc_timeout)
        except (RPCError, TimeoutError, OSError, RuntimeError) as exc:
            return Result.fail(
                _map_temporal_error(
                    exc,
                    operation="trigger_schedule",
                    resource_id=cleaned_id,
                    not_found_code="SCHEDULE_NOT_FOUND",
                    not_found_message=f"Temporal schedule '{cleaned_id}' was not found.",
                    fallback_code="TEMPORAL_SCHEDULE_TRIGGER_FAILED",
                    fallback_message=f"Failed to trigger schedule '{cleaned_id}'.",
                )
            )
        return Result.ok(None)
