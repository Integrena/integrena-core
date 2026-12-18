"""History timeline extraction and schedule cadence formatting for TemporalWorkflowInspector."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from temporalio.api.enums.v1 import EventType
from temporalio.api.history.v1 import HistoryEvent
from temporalio.client import (
    ScheduleListActionStartWorkflow,
    ScheduleListDescription,
    ScheduleSpec,
    WorkflowExecution,
)

from security import scrub_string_value
from temporal.inspector._models import (
    WorkflowExecutionSummary,
    WorkflowScheduleSummary,
    WorkflowTimelineStep,
    WorkflowTimelineStepKind,
    WorkflowTimelineStepStatus,
    duration_ms,
    event_timestamp_utc,
    map_sdk_status,
)


def extract_timeline_steps(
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
        ts = event_timestamp_utc(evt)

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
            activity_names[event_id] = sched_attrs.activity_type.name or "activity"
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
                    duration_ms=duration_ms(activity_started_at.get(sched_id), ts),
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
                    duration_ms=duration_ms(activity_started_at.get(sched_id), ts),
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


def format_schedule_cadence(spec: ScheduleSpec | None) -> str:
    if spec is None:
        return "custom"
    if spec.intervals:
        every_sec = max(1, int(spec.intervals[0].every.total_seconds()))
        hours, rem = divmod(every_sec, 3600)
        mins, secs = divmod(rem, 60)
        parts: list[str] = []
        if hours:
            parts.append(f"{hours}h")
        if mins:
            parts.append(f"{mins}m")
        if secs or not parts:
            parts.append(f"{secs}s")
        return f"Every {' '.join(parts)}"
    if spec.cron_expressions:
        return spec.cron_expressions[0]
    return "custom"


def map_execution_summary(wf: WorkflowExecution) -> WorkflowExecutionSummary:
    return WorkflowExecutionSummary(
        workflow_id=wf.id,
        run_id=wf.run_id,
        workflow_type=wf.workflow_type,
        status=map_sdk_status(wf.status),
        task_queue=wf.task_queue,
        start_time_utc=wf.start_time,
        close_time_utc=wf.close_time,
        execution_duration_ms=duration_ms(wf.start_time, wf.close_time),
        history_length=wf.history_length,
    )


def map_schedule_entry(entry: ScheduleListDescription) -> WorkflowScheduleSummary:
    sched = entry.schedule
    info = entry.info
    wf_type = "unknown"
    if sched is not None and isinstance(sched.action, ScheduleListActionStartWorkflow):
        wf_type = sched.action.workflow or "unknown"
    paused = bool(sched.state.paused) if sched is not None and sched.state is not None else False
    notes = (
        sched.state.note
        if sched is not None and sched.state is not None and sched.state.note
        else None
    )
    return WorkflowScheduleSummary(
        schedule_id=entry.id,
        workflow_type=wf_type,
        paused=paused,
        notes=notes,
        cadence_label=format_schedule_cadence(sched.spec if sched is not None else None),
        next_action_utc=(
            info.next_action_times[0] if info is not None and info.next_action_times else None
        ),
        recent_action_count=len(info.recent_actions) if info is not None else 0,
    )
