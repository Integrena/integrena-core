"""SRP unit tests for TemporalWorkflowInspector query builder, token codec, timeline, and client ops."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import cast

import pytest
from google.protobuf.timestamp_pb2 import Timestamp
from temporalio.api.common.v1 import ActivityType, WorkflowType
from temporalio.api.enums.v1 import EventType
from temporalio.api.failure.v1 import Failure
from temporalio.api.history.v1 import (
    ActivityTaskCompletedEventAttributes,
    ActivityTaskFailedEventAttributes,
    ActivityTaskScheduledEventAttributes,
    ActivityTaskStartedEventAttributes,
    ActivityTaskTimedOutEventAttributes,
    HistoryEvent,
    WorkflowExecutionFailedEventAttributes,
    WorkflowExecutionStartedEventAttributes,
    WorkflowExecutionTerminatedEventAttributes,
)
from temporalio.client import (
    Client,
    ScheduleListActionStartWorkflow,
)
from temporalio.client import (
    WorkflowExecutionStatus as SdkWorkflowExecutionStatus,
)
from temporalio.service import RPCError, RPCStatusCode

from temporal import (
    TemporalWorkflowInspector,
    WorkflowExecutionStatus,
    WorkflowTimelineStepKind,
    WorkflowTimelineStepStatus,
    build_visibility_query,
    decode_next_page_token,
    encode_next_page_token,
)
from temporal.inspector import _map_temporal_error


def _pb_timestamp(dt: datetime) -> Timestamp:
    ts = Timestamp()
    ts.FromDatetime(dt)
    return ts


@dataclass(frozen=True)
class _FakeWorkflowExecution:
    id: str
    run_id: str
    workflow_type: str
    status: SdkWorkflowExecutionStatus | None
    task_queue: str
    start_time: datetime | None
    close_time: datetime | None
    history_length: int


@dataclass(frozen=True)
class _FakeIntervalSpec:
    every: timedelta


@dataclass(frozen=True)
class _FakeScheduleSpec:
    intervals: tuple[_FakeIntervalSpec, ...] = ()
    cron_expressions: tuple[str, ...] = ()


@dataclass(frozen=True)
class _FakeScheduleState:
    paused: bool = False
    note: str = ""


@dataclass(frozen=True)
class _FakeScheduleDef:
    action: object
    state: _FakeScheduleState | None = None
    spec: _FakeScheduleSpec | None = None


@dataclass(frozen=True)
class _FakeScheduleInfo:
    next_action_times: tuple[datetime, ...] = ()
    recent_actions: tuple[object, ...] = ()


@dataclass(frozen=True)
class _FakeScheduleListEntry:
    id: str
    schedule: _FakeScheduleDef | None
    info: _FakeScheduleInfo | None


class _FakePageIterator[T]:
    def __init__(
        self,
        items: Sequence[T],
        *,
        next_page_token: bytes | None = None,
        error: BaseException | None = None,
    ) -> None:
        self.current_page: tuple[T, ...] = tuple(items)
        self.next_page_token: bytes | None = next_page_token
        self._error = error

    async def fetch_next_page(self, *, page_size: int | None = None) -> None:
        _ = page_size
        if self._error is not None:
            raise self._error


@dataclass
class _FakeWorkflowHandle:
    description: _FakeWorkflowExecution
    events: Sequence[HistoryEvent] = ()
    describe_error: BaseException | None = None
    cancel_error: BaseException | None = None
    terminate_error: BaseException | None = None
    cancel_reasons: list[str] = field(default_factory=list)
    terminate_reasons: list[str] = field(default_factory=list)

    async def describe(self, *, rpc_timeout: timedelta | None = None) -> _FakeWorkflowExecution:
        _ = rpc_timeout
        if self.describe_error is not None:
            raise self.describe_error
        return self.description

    async def fetch_history_events(
        self,
        *,
        page_size: int | None = None,
        rpc_timeout: timedelta | None = None,
    ) -> AsyncIterator[HistoryEvent]:
        _ = (page_size, rpc_timeout)
        for evt in self.events:
            yield evt

    async def cancel(self, *, reason: str = "", rpc_timeout: timedelta | None = None) -> None:
        _ = rpc_timeout
        if self.cancel_error is not None:
            raise self.cancel_error
        self.cancel_reasons.append(reason)

    async def terminate(self, *, reason: str = "", rpc_timeout: timedelta | None = None) -> None:
        _ = rpc_timeout
        if self.terminate_error is not None:
            raise self.terminate_error
        self.terminate_reasons.append(reason)


@dataclass
class _FakeScheduleHandle:
    pause_error: BaseException | None = None
    unpause_error: BaseException | None = None
    trigger_error: BaseException | None = None
    pause_notes: list[str] = field(default_factory=list)
    unpause_notes: list[str] = field(default_factory=list)
    trigger_count: int = 0

    async def pause(self, *, note: str = "", rpc_timeout: timedelta | None = None) -> None:
        _ = rpc_timeout
        if self.pause_error is not None:
            raise self.pause_error
        self.pause_notes.append(note)

    async def unpause(self, *, note: str = "", rpc_timeout: timedelta | None = None) -> None:
        _ = rpc_timeout
        if self.unpause_error is not None:
            raise self.unpause_error
        self.unpause_notes.append(note)

    async def trigger(self, *, rpc_timeout: timedelta | None = None) -> None:
        _ = rpc_timeout
        if self.trigger_error is not None:
            raise self.trigger_error
        self.trigger_count += 1


class _FakeTemporalClient:
    def __init__(
        self,
        *,
        workflow_iterator: _FakePageIterator[_FakeWorkflowExecution] | None = None,
        workflow_handle: _FakeWorkflowHandle | None = None,
        schedule_iterator: _FakePageIterator[_FakeScheduleListEntry] | None = None,
        schedule_handle: _FakeScheduleHandle | None = None,
    ) -> None:
        self._workflow_iterator = workflow_iterator or _FakePageIterator(())
        self._workflow_handle = workflow_handle
        self._schedule_iterator = schedule_iterator or _FakePageIterator(())
        self._schedule_handle = schedule_handle or _FakeScheduleHandle()
        self.last_query: str | None = None

    def list_workflows(
        self,
        *,
        query: str | None = None,
        page_size: int = 25,
        next_page_token: bytes | None = None,
        rpc_timeout: timedelta | None = None,
    ) -> _FakePageIterator[_FakeWorkflowExecution]:
        _ = (page_size, next_page_token, rpc_timeout)
        self.last_query = query
        return self._workflow_iterator

    def get_workflow_handle(
        self, workflow_id: str, *, run_id: str | None = None
    ) -> _FakeWorkflowHandle:
        _ = (workflow_id, run_id)
        if self._workflow_handle is None:
            raise RuntimeError("No fake workflow handle configured")
        return self._workflow_handle

    async def list_schedules(
        self,
        *,
        query: str | None = None,
        page_size: int = 25,
        next_page_token: bytes | None = None,
        rpc_timeout: timedelta | None = None,
    ) -> _FakePageIterator[_FakeScheduleListEntry]:
        _ = (query, page_size, next_page_token, rpc_timeout)
        return self._schedule_iterator

    def get_schedule_handle(self, schedule_id: str) -> _FakeScheduleHandle:
        _ = schedule_id
        return self._schedule_handle


@pytest.mark.unit
def test_build_visibility_query_composes_valid_filters() -> None:
    res = build_visibility_query(
        status=WorkflowExecutionStatus.FAILED,
        workflow_type="energy.ReplayWorkflow",
        task_queue="default",
        workflow_id_prefix="replay/batch:01",
    )
    assert res.is_ok
    assert res.unwrap() == (
        "ExecutionStatus = 'Failed' "
        "AND WorkflowType = 'energy.ReplayWorkflow' "
        "AND TaskQueue = 'default' "
        "AND WorkflowId STARTS_WITH 'replay/batch:01'"
    )


@pytest.mark.unit
def test_build_visibility_query_rejects_unknown_status() -> None:
    res = build_visibility_query(status=WorkflowExecutionStatus.UNKNOWN)
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_WORKFLOW_STATUS"


@pytest.mark.unit
@pytest.mark.parametrize(
    "malicious_input",
    [
        "energy.ReplayWorkflow' OR '1'='1",
        "bad; DROP TABLE executions",
        "has space",
        "x" * 129,
    ],
)
def test_build_visibility_query_rejects_injection_payloads(malicious_input: str) -> None:
    res = build_visibility_query(workflow_type=malicious_input)
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_WORKFLOW_FILTER"


@pytest.mark.unit
def test_build_visibility_query_rejects_invalid_task_queue() -> None:
    res = build_visibility_query(task_queue="bad queue")
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_WORKFLOW_FILTER"


@pytest.mark.unit
def test_build_visibility_query_rejects_invalid_workflow_id_prefix() -> None:
    res = build_visibility_query(workflow_id_prefix="bad'prefix")
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_WORKFLOW_FILTER"


@pytest.mark.unit
def test_page_token_roundtrip_preserves_bytes() -> None:
    raw = b"\x00\x01cursor-token-abc"
    encoded = encode_next_page_token(raw)
    assert encoded is not None
    decoded = decode_next_page_token(encoded)
    assert decoded.is_ok
    assert decoded.unwrap() == raw
    assert encode_next_page_token(None) is None
    assert decode_next_page_token("   ").unwrap() is None


@pytest.mark.unit
@pytest.mark.parametrize("bad_cursor", ["!!!invalid$$$", "a", "a" * 5000])
def test_decode_page_token_rejects_invalid_cursors(bad_cursor: str) -> None:
    res = decode_next_page_token(bad_cursor)
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_PAGE_TOKEN"


@pytest.mark.unit
def test_extract_timeline_steps_includes_terminated_event_with_scrubbed_reason() -> None:
    inspector = TemporalWorkflowInspector()
    evt = HistoryEvent(
        event_id=9,
        event_type=EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED,
        workflow_execution_terminated_event_attributes=WorkflowExecutionTerminatedEventAttributes(
            reason="Stopped due to Bearer secret-token-abc"
        ),
    )
    steps = inspector._extract_timeline_steps([evt], fallback_workflow_type="energy.ReplayWorkflow")
    assert len(steps) == 1
    assert steps[0].status is WorkflowTimelineStepStatus.TERMINATED
    assert steps[0].error_message is not None
    assert "secret-token-abc" not in steps[0].error_message


@pytest.mark.unit
def test_extract_timeline_steps_maps_full_lifecycle_events() -> None:
    inspector = TemporalWorkflowInspector()
    t0 = datetime(2026, 6, 1, 10, 0, 0, tzinfo=UTC)
    events = [
        HistoryEvent(
            event_id=1,
            event_type=EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
            event_time=_pb_timestamp(t0),
            workflow_execution_started_event_attributes=WorkflowExecutionStartedEventAttributes(
                workflow_type=WorkflowType(name="energy.ReplayWorkflow")
            ),
        ),
        HistoryEvent(
            event_id=2,
            event_type=EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
            event_time=_pb_timestamp(t0 + timedelta(seconds=1)),
            activity_task_scheduled_event_attributes=ActivityTaskScheduledEventAttributes(
                activity_type=ActivityType(name="energy.run_replay")
            ),
        ),
        HistoryEvent(
            event_id=3,
            event_type=EventType.EVENT_TYPE_ACTIVITY_TASK_STARTED,
            event_time=_pb_timestamp(t0 + timedelta(seconds=2)),
            activity_task_started_event_attributes=ActivityTaskStartedEventAttributes(
                scheduled_event_id=2, attempt=2
            ),
        ),
        HistoryEvent(
            event_id=4,
            event_type=EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
            event_time=_pb_timestamp(t0 + timedelta(seconds=3)),
            activity_task_completed_event_attributes=ActivityTaskCompletedEventAttributes(
                scheduled_event_id=2
            ),
        ),
        HistoryEvent(
            event_id=5,
            event_type=EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED,
            event_time=_pb_timestamp(t0 + timedelta(seconds=4)),
            activity_task_failed_event_attributes=ActivityTaskFailedEventAttributes(
                scheduled_event_id=2,
                failure=Failure(message="failed Bearer top-secret-xyz"),
            ),
        ),
        HistoryEvent(
            event_id=6,
            event_type=EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
            event_time=_pb_timestamp(t0 + timedelta(seconds=5)),
            activity_task_timed_out_event_attributes=ActivityTaskTimedOutEventAttributes(
                scheduled_event_id=2
            ),
        ),
        HistoryEvent(
            event_id=7,
            event_type=EventType.EVENT_TYPE_TIMER_STARTED,
            event_time=_pb_timestamp(t0 + timedelta(seconds=6)),
        ),
        HistoryEvent(
            event_id=8,
            event_type=EventType.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
            event_time=_pb_timestamp(t0 + timedelta(seconds=7)),
        ),
        HistoryEvent(
            event_id=9,
            event_type=EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED,
            event_time=_pb_timestamp(t0 + timedelta(seconds=8)),
        ),
        HistoryEvent(
            event_id=10,
            event_type=EventType.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT,
            event_time=_pb_timestamp(t0 + timedelta(seconds=9)),
        ),
        HistoryEvent(
            event_id=11,
            event_type=EventType.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED,
            event_time=_pb_timestamp(t0 + timedelta(seconds=10)),
            workflow_execution_failed_event_attributes=WorkflowExecutionFailedEventAttributes(
                failure=Failure(message="fatal Bearer hidden-token")
            ),
        ),
    ]

    steps = inspector._extract_timeline_steps(events, fallback_workflow_type="fallback.Flow")

    assert len(steps) == 9
    assert steps[0].status is WorkflowTimelineStepStatus.STARTED
    assert steps[1].step_kind is WorkflowTimelineStepKind.ACTIVITY
    assert steps[1].attempt == 2
    assert steps[1].duration_ms == 1000
    assert steps[2].status is WorkflowTimelineStepStatus.FAILED
    assert steps[2].error_message is not None and "top-secret-xyz" not in steps[2].error_message
    assert steps[3].status is WorkflowTimelineStepStatus.TIMED_OUT
    assert steps[4].step_kind is WorkflowTimelineStepKind.TIMER
    assert steps[5].status is WorkflowTimelineStepStatus.COMPLETED
    assert steps[6].status is WorkflowTimelineStepStatus.CANCELED
    assert steps[7].status is WorkflowTimelineStepStatus.TIMED_OUT
    assert steps[8].status is WorkflowTimelineStepStatus.FAILED
    assert steps[8].error_message is not None and "hidden-token" not in steps[8].error_message


@pytest.mark.unit
def test_map_temporal_error_sanitizes_internal_grpc_details() -> None:
    err = _map_temporal_error(
        RPCError("internal-grpc-host:7233 connection reset", RPCStatusCode.UNAVAILABLE, b""),
        operation="cancel_workflow",
        resource_id="wf-1",
        not_found_code="WORKFLOW_NOT_FOUND",
        not_found_message="not found",
        fallback_code="TEMPORAL_CANCEL_FAILED",
        fallback_message="Failed to cancel workflow 'wf-1'.",
    )
    assert err.code == "TEMPORAL_CANCEL_FAILED"
    assert "internal-grpc-host" not in err.message

    not_found = _map_temporal_error(
        RPCError("missing", RPCStatusCode.NOT_FOUND, b""),
        operation="cancel_workflow",
        resource_id="wf-1",
        not_found_code="WORKFLOW_NOT_FOUND",
        not_found_message="missing workflow",
        fallback_code="TEMPORAL_CANCEL_FAILED",
        fallback_message="Failed",
    )
    assert not_found.code == "WORKFLOW_NOT_FOUND"

    invalid = _map_temporal_error(
        RPCError("bad arg", RPCStatusCode.INVALID_ARGUMENT, b""),
        operation="cancel_workflow",
        resource_id="wf-1",
        not_found_code="WORKFLOW_NOT_FOUND",
        not_found_message="not found",
        fallback_code="TEMPORAL_CANCEL_FAILED",
        fallback_message="Failed",
    )
    assert invalid.code == "TEMPORAL_INVALID_ARGUMENT"

    conflict = _map_temporal_error(
        RPCError("already completed", RPCStatusCode.FAILED_PRECONDITION, b""),
        operation="cancel_workflow",
        resource_id="wf-1",
        not_found_code="WORKFLOW_NOT_FOUND",
        not_found_message="not found",
        fallback_code="TEMPORAL_CANCEL_FAILED",
        fallback_message="Failed to cancel workflow 'wf-1'.",
    )
    assert conflict.code == "TEMPORAL_STATE_CONFLICT"


@pytest.mark.unit
async def test_list_workflows_returns_paginated_summaries() -> None:
    inspector = TemporalWorkflowInspector()
    t0 = datetime(2026, 6, 1, 10, 0, 0, tzinfo=UTC)
    fake_client = _FakeTemporalClient(
        workflow_iterator=_FakePageIterator(
            [
                _FakeWorkflowExecution(
                    id="wf-1",
                    run_id="run-1",
                    workflow_type="energy.ReplayWorkflow",
                    status=SdkWorkflowExecutionStatus.COMPLETED,
                    task_queue="default",
                    start_time=t0,
                    close_time=t0 + timedelta(milliseconds=450),
                    history_length=12,
                ),
                _FakeWorkflowExecution(
                    id="wf-2",
                    run_id="run-2",
                    workflow_type="energy.OutageEscalationSweepWorkflow",
                    status=None,
                    task_queue="critical",
                    start_time=t0,
                    close_time=None,
                    history_length=4,
                ),
            ],
            next_page_token=b"page-2",
        )
    )

    res = await inspector.list_workflows(
        cast("Client", fake_client),
        status=WorkflowExecutionStatus.COMPLETED,
        page_size=200,
    )

    assert res.is_ok
    page = res.unwrap()
    assert len(page.items) == 2
    assert page.items[0].execution_duration_ms == 450
    assert page.items[1].status is WorkflowExecutionStatus.UNKNOWN
    assert page.items[1].execution_duration_ms is None
    assert page.next_page_token == encode_next_page_token(b"page-2")
    assert fake_client.last_query == "ExecutionStatus = 'Completed'"


@pytest.mark.unit
async def test_list_workflows_propagates_errors() -> None:
    inspector = TemporalWorkflowInspector()
    bad_filter = await inspector.list_workflows(
        cast("Client", _FakeTemporalClient()),
        workflow_type="bad;drop",
    )
    assert bad_filter.is_err and bad_filter.unwrap_err().code == "INVALID_WORKFLOW_FILTER"

    bad_token = await inspector.list_workflows(
        cast("Client", _FakeTemporalClient()),
        next_page_token="$$$",
    )
    assert bad_token.is_err and bad_token.unwrap_err().code == "INVALID_PAGE_TOKEN"

    rpc_fail = await inspector.list_workflows(
        cast(
            "Client",
            _FakeTemporalClient(
                workflow_iterator=_FakePageIterator(
                    (),
                    error=RPCError("down", RPCStatusCode.UNAVAILABLE, b""),
                )
            ),
        )
    )
    assert rpc_fail.is_err and rpc_fail.unwrap_err().code == "TEMPORAL_UNAVAILABLE"


@pytest.mark.unit
async def test_get_workflow_detail_truncates_large_histories() -> None:
    inspector = TemporalWorkflowInspector(max_history_events=50)
    t0 = datetime(2026, 6, 1, 10, 0, 0, tzinfo=UTC)
    events = [
        HistoryEvent(
            event_id=i + 1,
            event_type=EventType.EVENT_TYPE_TIMER_STARTED,
            event_time=_pb_timestamp(t0 + timedelta(seconds=i)),
        )
        for i in range(60)
    ]
    handle = _FakeWorkflowHandle(
        description=_FakeWorkflowExecution(
            id="wf-long",
            run_id="run-long",
            workflow_type="energy.ReplayWorkflow",
            status=SdkWorkflowExecutionStatus.RUNNING,
            task_queue="default",
            start_time=t0,
            close_time=None,
            history_length=60,
        ),
        events=events,
    )

    res = await inspector.get_workflow_detail(
        cast("Client", _FakeTemporalClient(workflow_handle=handle)),
        workflow_id="wf-long",
        run_id="run-long",
    )

    assert res.is_ok
    detail = res.unwrap()
    assert detail.history_truncated is True
    assert len(detail.steps) == 50
    assert detail.total_history_length == 60


@pytest.mark.unit
async def test_get_workflow_detail_handles_errors() -> None:
    inspector = TemporalWorkflowInspector()
    client = cast(
        "Client",
        _FakeTemporalClient(
            workflow_handle=_FakeWorkflowHandle(
                description=_FakeWorkflowExecution(
                    id="wf-1",
                    run_id="run-1",
                    workflow_type="wf",
                    status=SdkWorkflowExecutionStatus.RUNNING,
                    task_queue="default",
                    start_time=None,
                    close_time=None,
                    history_length=0,
                ),
                describe_error=RPCError("not found", RPCStatusCode.NOT_FOUND, b""),
            )
        ),
    )

    empty_id = await inspector.get_workflow_detail(client, workflow_id="   ")
    assert empty_id.is_err and empty_id.unwrap_err().code == "INVALID_WORKFLOW_ID"

    bad_run = await inspector.get_workflow_detail(client, workflow_id="wf-1", run_id="bad run!")
    assert bad_run.is_err and bad_run.unwrap_err().code == "INVALID_RUN_ID"

    not_found = await inspector.get_workflow_detail(client, workflow_id="wf-1")
    assert not_found.is_err and not_found.unwrap_err().code == "WORKFLOW_NOT_FOUND"


@pytest.mark.unit
async def test_cancel_workflow_lifecycle() -> None:
    inspector = TemporalWorkflowInspector()
    handle = _FakeWorkflowHandle(
        description=_FakeWorkflowExecution(
            id="wf-1",
            run_id="run-1",
            workflow_type="wf",
            status=SdkWorkflowExecutionStatus.RUNNING,
            task_queue="default",
            start_time=None,
            close_time=None,
            history_length=1,
        )
    )
    client = cast("Client", _FakeTemporalClient(workflow_handle=handle))

    ok = await inspector.cancel_workflow(client, workflow_id="wf-1", reason="  operator stop  ")
    assert ok.is_ok
    assert handle.cancel_reasons == ["operator stop"]

    bad_id = await inspector.cancel_workflow(client, workflow_id="")
    assert bad_id.is_err and bad_id.unwrap_err().code == "INVALID_WORKFLOW_ID"

    bad_run = await inspector.cancel_workflow(client, workflow_id="wf-1", run_id="bad/run")
    assert bad_run.is_err and bad_run.unwrap_err().code == "INVALID_RUN_ID"

    handle.cancel_error = RuntimeError("transport closed")
    failed = await inspector.cancel_workflow(client, workflow_id="wf-1")
    assert failed.is_err and failed.unwrap_err().code == "TEMPORAL_CANCEL_FAILED"


@pytest.mark.unit
async def test_terminate_workflow_lifecycle() -> None:
    inspector = TemporalWorkflowInspector()
    handle = _FakeWorkflowHandle(
        description=_FakeWorkflowExecution(
            id="wf-2",
            run_id="run-2",
            workflow_type="wf",
            status=SdkWorkflowExecutionStatus.RUNNING,
            task_queue="default",
            start_time=None,
            close_time=None,
            history_length=1,
        )
    )
    client = cast("Client", _FakeTemporalClient(workflow_handle=handle))

    ok = await inspector.terminate_workflow(client, workflow_id="wf-2", reason="  emergency  ")
    assert ok.is_ok
    assert handle.terminate_reasons == ["emergency"]

    bad_id = await inspector.terminate_workflow(client, workflow_id="", reason="x")
    assert bad_id.is_err and bad_id.unwrap_err().code == "INVALID_WORKFLOW_ID"

    bad_run = await inspector.terminate_workflow(
        client, workflow_id="wf-2", reason="x", run_id="bad run"
    )
    assert bad_run.is_err and bad_run.unwrap_err().code == "INVALID_RUN_ID"

    handle.terminate_error = TimeoutError("rpc timeout")
    failed = await inspector.terminate_workflow(client, workflow_id="wf-2", reason="x")
    assert failed.is_err and failed.unwrap_err().code == "TEMPORAL_TERMINATE_FAILED"


@pytest.mark.unit
async def test_list_schedules_formats_cadence_types() -> None:
    inspector = TemporalWorkflowInspector()
    next_run = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)
    entries = [
        _FakeScheduleListEntry(
            id="sched-interval",
            schedule=_FakeScheduleDef(
                action=ScheduleListActionStartWorkflow(
                    workflow="energy.ConnectionEntitySyncWorkflow"
                ),
                state=_FakeScheduleState(paused=True, note="Maintenance window"),
                spec=_FakeScheduleSpec(
                    intervals=(_FakeIntervalSpec(every=timedelta(hours=1, minutes=15, seconds=30)),)
                ),
            ),
            info=_FakeScheduleInfo(next_action_times=(next_run,), recent_actions=(object(),)),
        ),
        _FakeScheduleListEntry(
            id="sched-cron",
            schedule=_FakeScheduleDef(
                action=ScheduleListActionStartWorkflow(
                    workflow="energy.OutageEscalationSweepWorkflow"
                ),
                state=_FakeScheduleState(paused=False, note=""),
                spec=_FakeScheduleSpec(cron_expressions=("*/15 * * * *",)),
            ),
            info=_FakeScheduleInfo(),
        ),
        _FakeScheduleListEntry(
            id="sched-custom",
            schedule=_FakeScheduleDef(action=object(), state=None, spec=_FakeScheduleSpec()),
            info=None,
        ),
    ]

    res = await inspector.list_schedules(
        cast(
            "Client",
            _FakeTemporalClient(
                schedule_iterator=_FakePageIterator(entries, next_page_token=b"sched-next")
            ),
        )
    )

    assert res.is_ok
    page = res.unwrap()
    assert len(page.items) == 3
    assert page.items[0].cadence_label == "Every 1h 15m 30s"
    assert page.items[0].paused is True
    assert page.items[0].notes == "Maintenance window"
    assert page.items[0].next_action_utc == next_run
    assert page.items[0].recent_action_count == 1
    assert page.items[1].cadence_label == "*/15 * * * *"
    assert page.items[2].cadence_label == "custom"
    assert page.items[2].workflow_type == "unknown"
    assert page.next_page_token == encode_next_page_token(b"sched-next")


@pytest.mark.unit
async def test_list_schedules_handles_errors() -> None:
    inspector = TemporalWorkflowInspector()
    bad_token = await inspector.list_schedules(
        cast("Client", _FakeTemporalClient()), next_page_token="$$$"
    )
    assert bad_token.is_err and bad_token.unwrap_err().code == "INVALID_PAGE_TOKEN"

    rpc_err = await inspector.list_schedules(
        cast(
            "Client",
            _FakeTemporalClient(
                schedule_iterator=_FakePageIterator(
                    (), error=RPCError("unavailable", RPCStatusCode.UNAVAILABLE, b"")
                )
            ),
        )
    )
    assert rpc_err.is_err and rpc_err.unwrap_err().code == "TEMPORAL_UNAVAILABLE"


@pytest.mark.unit
async def test_schedule_control_operations_lifecycle() -> None:
    inspector = TemporalWorkflowInspector()
    handle = _FakeScheduleHandle()
    client = cast("Client", _FakeTemporalClient(schedule_handle=handle))

    assert (await inspector.pause_schedule(client, schedule_id="sched-1", note="  hold  ")).is_ok
    assert (await inspector.unpause_schedule(client, schedule_id="sched-1", note="  go  ")).is_ok
    assert (await inspector.trigger_schedule(client, schedule_id="sched-1")).is_ok
    assert handle.pause_notes == ["hold"]
    assert handle.unpause_notes == ["go"]
    assert handle.trigger_count == 1

    assert (await inspector.pause_schedule(client, schedule_id="  ", note="x")).is_err
    assert (await inspector.unpause_schedule(client, schedule_id="  ", note="x")).is_err
    assert (await inspector.trigger_schedule(client, schedule_id="  ")).is_err

    handle.pause_error = RPCError("missing", RPCStatusCode.NOT_FOUND, b"")
    handle.unpause_error = RuntimeError("boom")
    handle.trigger_error = TimeoutError("slow")

    p_err = await inspector.pause_schedule(client, schedule_id="sched-1", note="x")
    u_err = await inspector.unpause_schedule(client, schedule_id="sched-1", note="x")
    t_err = await inspector.trigger_schedule(client, schedule_id="sched-1")

    assert p_err.is_err and p_err.unwrap_err().code == "SCHEDULE_NOT_FOUND"
    assert u_err.is_err and u_err.unwrap_err().code == "TEMPORAL_SCHEDULE_UNPAUSE_FAILED"
    assert t_err.is_err and t_err.unwrap_err().code == "TEMPORAL_SCHEDULE_TRIGGER_FAILED"


@pytest.mark.unit
def test_build_visibility_query_workflow_types_deduplicates_and_rejects_blank_or_oversized() -> (
    None
):
    single = build_visibility_query(
        workflow_types=["energy.OutageBatchWorkflow", "energy.OutageBatchWorkflow"]
    )
    assert single.is_ok
    assert single.unwrap() == "WorkflowType = 'energy.OutageBatchWorkflow'"

    multi = build_visibility_query(
        workflow_types=["energy.OutageBatchWorkflow", "energy.AmiBatchProcessingWorkflow"]
    )
    assert multi.is_ok
    assert (
        multi.unwrap()
        == "WorkflowType IN ('energy.OutageBatchWorkflow', 'energy.AmiBatchProcessingWorkflow')"
    )

    blank = build_visibility_query(workflow_types=["   ", ""])
    assert blank.is_err
    assert blank.unwrap_err().code == "INVALID_WORKFLOW_FILTER"

    oversized = build_visibility_query(workflow_types=[f"energy.Workflow{i}" for i in range(51)])
    assert oversized.is_err
    assert oversized.unwrap_err().code == "INVALID_WORKFLOW_FILTER"
