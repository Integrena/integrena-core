"""DTOs, enums, and SDK mapping helpers for TemporalWorkflowInspector."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from temporalio.api.history.v1 import HistoryEvent
from temporalio.client import WorkflowExecutionStatus as SdkWorkflowExecutionStatus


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


VISIBILITY_STATUS_MAP: dict[WorkflowExecutionStatus, str] = {
    WorkflowExecutionStatus.RUNNING: "Running",
    WorkflowExecutionStatus.COMPLETED: "Completed",
    WorkflowExecutionStatus.FAILED: "Failed",
    WorkflowExecutionStatus.CANCELED: "Canceled",
    WorkflowExecutionStatus.TERMINATED: "Terminated",
    WorkflowExecutionStatus.CONTINUED_AS_NEW: "ContinuedAsNew",
    WorkflowExecutionStatus.TIMED_OUT: "TimedOut",
}

SDK_STATUS_MAP: dict[SdkWorkflowExecutionStatus, WorkflowExecutionStatus] = {
    SdkWorkflowExecutionStatus.RUNNING: WorkflowExecutionStatus.RUNNING,
    SdkWorkflowExecutionStatus.COMPLETED: WorkflowExecutionStatus.COMPLETED,
    SdkWorkflowExecutionStatus.FAILED: WorkflowExecutionStatus.FAILED,
    SdkWorkflowExecutionStatus.CANCELED: WorkflowExecutionStatus.CANCELED,
    SdkWorkflowExecutionStatus.TERMINATED: WorkflowExecutionStatus.TERMINATED,
    SdkWorkflowExecutionStatus.CONTINUED_AS_NEW: WorkflowExecutionStatus.CONTINUED_AS_NEW,
    SdkWorkflowExecutionStatus.TIMED_OUT: WorkflowExecutionStatus.TIMED_OUT,
}


def map_sdk_status(status: SdkWorkflowExecutionStatus | None) -> WorkflowExecutionStatus:
    if status is None:
        return WorkflowExecutionStatus.UNKNOWN
    return SDK_STATUS_MAP.get(status, WorkflowExecutionStatus.UNKNOWN)


def duration_ms(start: datetime | None, end: datetime | None) -> int | None:
    if start is None or end is None:
        return None
    delta = (end - start).total_seconds() * 1000.0
    return max(0, int(delta))


def event_timestamp_utc(evt: HistoryEvent) -> datetime | None:
    if not evt.HasField("event_time"):
        return None
    return evt.event_time.ToDatetime(tzinfo=UTC)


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
