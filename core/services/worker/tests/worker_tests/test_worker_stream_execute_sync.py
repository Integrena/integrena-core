"""Unit tests for TemporalStreamBridge EXECUTE_SYNC mode, consumer loop, and cell catalog."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import cast

import pytest
from temporalio.client import Client, WorkflowFailureError
from temporalio.exceptions import ApplicationError

from config import RuntimeSettings
from energy.workflows.contracts import (
    DEFAULT_OUTAGE_CONSUMER_GROUP,
    OUTAGE_TELEMETRY_TRIGGER_NAME,
)
from pubsub import BatchDisposition, ConsumerVerdict, ReceivedMessage
from seedwork import Result, ValidationError
from temporal import (
    ActivityQueueTarget,
    StreamBatchWorkflowInput,
    StreamBatchWorkflowOutcome,
    StreamMessageCoordinateDto,
    WorkflowTaskQueue,
    collect_activities_for_tier,
    resolve_activity_name,
)
from worker.catalog import default_cell_stream_triggers, default_cell_workflow_catalog
from worker.dependencies import build_worker_dependencies
from worker.runner import run_stream_consumer_loop
from worker.stream_bridge import (
    TemporalStreamBridge,
    build_stream_batch_chunks,
    outcome_to_batch_disposition,
)

from ._worker_test_fakes import _FakeBatchConsumer, _sample_stream_messages


@pytest.mark.unit
def test_default_cell_workflow_catalog_discovers_all_12_tiered_workflows() -> None:
    catalog = default_cell_workflow_catalog(("energy",))
    names = catalog.workflow_type_names()
    assert len(catalog.all_workflows()) == 12
    assert {names[wf] for wf in catalog.workflows_for_tier(WorkflowTaskQueue.CRITICAL)} == {
        "energy.OutageBatchWorkflow",
        "energy.OutageEscalationSweepWorkflow",
        "platform.CriticalNotificationDispatchWorkflow",
    }
    assert {names[wf] for wf in catalog.workflows_for_tier(WorkflowTaskQueue.DEFAULT)} == {
        "energy.ConnectionEntitySyncWorkflow",
        "energy.HesVendorExtractChildWorkflow",
        "energy.MdmHesExtractWorkflow",
        "energy.MeterAssetSyncWorkflow",
        "energy.RemoteDisconnectBatchWorkflow",
        "energy.ReplayWorkflow",
        "energy.ServiceOrderSyncWorkflow",
        "energy.WorkOrderSyncWorkflow",
        "platform.NotificationDispatchWorkflow",
    }
    assert catalog.workflows_for_tier(WorkflowTaskQueue.BATCH) == ()


@pytest.mark.unit
def test_default_cell_workflow_catalog_discovers_outage_stream_trigger() -> None:
    triggers = default_cell_stream_triggers(("energy",))
    spec = triggers.get(OUTAGE_TELEMETRY_TRIGGER_NAME)
    assert spec is not None
    assert spec.consumer_group == DEFAULT_OUTAGE_CONSUMER_GROUP
    assert spec.workflow_type_name == "energy.OutageBatchWorkflow"
    assert spec.task_queue is WorkflowTaskQueue.CRITICAL


@pytest.mark.unit
def test_build_stream_batch_chunks_splits_by_wire_byte_budget() -> None:
    spec = default_cell_stream_triggers(("energy",)).get(OUTAGE_TELEMETRY_TRIGGER_NAME)
    assert spec is not None
    chunks = build_stream_batch_chunks(spec, _sample_stream_messages(4), max_chunk_wire_bytes=1600)
    assert len(chunks) == 2
    assert sum(len(c.messages) for c in chunks) == 4


@pytest.mark.unit
def test_outcome_to_batch_disposition_maps_nack_batch_to_nack_all() -> None:
    disposition = outcome_to_batch_disposition(
        StreamBatchWorkflowOutcome(received_count=1, nack_batch=True)
    )
    assert disposition.default_verdict is ConsumerVerdict.NACK


@pytest.mark.unit
@pytest.mark.asyncio
async def test_temporal_stream_bridge_routes_rejected_coordinates_to_dlq() -> None:
    spec = default_cell_stream_triggers(("energy",)).get(OUTAGE_TELEMETRY_TRIGGER_NAME)
    assert spec is not None
    msgs = _sample_stream_messages(2)
    dispatched: list[StreamBatchWorkflowInput] = []

    async def _dispatch_ok(inp: StreamBatchWorkflowInput) -> StreamBatchWorkflowOutcome:
        dispatched.append(inp)
        return StreamBatchWorkflowOutcome(
            received_count=len(inp.messages),
            processed_count=len(inp.messages) - 1,
            rejected_coordinates=(StreamMessageCoordinateDto(ack_token=inp.messages[0].ack_token),),
        )

    bridge = TemporalStreamBridge(trigger=spec, dispatch_workflow=_dispatch_ok)
    assert (await bridge.handle_batch(())).default_verdict is ConsumerVerdict.ACK
    disp = await bridge.handle_batch(msgs)
    assert isinstance(disp, BatchDisposition)
    assert disp.verdict_for(msgs[0]) is ConsumerVerdict.REJECT
    assert disp.verdict_for(msgs[1]) is ConsumerVerdict.ACK
    assert len(dispatched) == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_temporal_stream_bridge_nacks_batch_on_connection_error() -> None:
    spec = default_cell_stream_triggers(("energy",)).get(OUTAGE_TELEMETRY_TRIGGER_NAME)
    assert spec is not None

    async def _dispatch_raise(_inp: StreamBatchWorkflowInput) -> StreamBatchWorkflowOutcome:
        raise ConnectionError("temporal unreachable")

    bridge = TemporalStreamBridge(trigger=spec, dispatch_workflow=_dispatch_raise)
    assert (
        await bridge.handle_batch(_sample_stream_messages(1))
    ).default_verdict is ConsumerVerdict.NACK


@pytest.mark.unit
@pytest.mark.asyncio
async def test_temporal_stream_bridge_rejects_oversized_messages_before_dispatch() -> None:
    spec = default_cell_stream_triggers(("energy",)).get(OUTAGE_TELEMETRY_TRIGGER_NAME)
    assert spec is not None
    msgs = _sample_stream_messages(2)

    async def _dispatch_ok(inp: StreamBatchWorkflowInput) -> StreamBatchWorkflowOutcome:
        return StreamBatchWorkflowOutcome(
            received_count=len(inp.messages),
            processed_count=len(inp.messages),
        )

    bridge = TemporalStreamBridge(trigger=spec, dispatch_workflow=_dispatch_ok)
    oversized_msg = ReceivedMessage(
        topic="energy.outages.realtime",
        ack_token="0:99",
        key="M-BIG",
        payload_bytes=b"x" * 1_200_000,
        headers={},
        timestamp_utc=datetime(2026, 6, 1, 10, 0, tzinfo=UTC),
        message_id="id-big",
        partition=0,
        offset=99,
    )
    mixed_disp = await bridge.handle_batch([oversized_msg, msgs[1]])
    assert mixed_disp.verdict_for(oversized_msg) is ConsumerVerdict.REJECT
    assert mixed_disp.verdict_for(msgs[1]) is ConsumerVerdict.ACK


@pytest.mark.unit
@pytest.mark.asyncio
async def test_temporal_stream_bridge_rejects_non_retryable_workflow_failure() -> None:
    spec = default_cell_stream_triggers(("energy",)).get(OUTAGE_TELEMETRY_TRIGGER_NAME)
    assert spec is not None
    msgs = _sample_stream_messages(1)

    async def _dispatch_terminal(_inp: StreamBatchWorkflowInput) -> StreamBatchWorkflowOutcome:
        raise WorkflowFailureError(
            cause=ApplicationError("invalid payload", type="VALIDATION_ERROR", non_retryable=True)
        )

    bridge = TemporalStreamBridge(trigger=spec, dispatch_workflow=_dispatch_terminal)
    disp = await bridge.handle_batch(msgs)
    assert disp.verdict_for(msgs[0]) is ConsumerVerdict.REJECT


@pytest.mark.unit
@pytest.mark.asyncio
async def test_collect_activities_for_cell_handlers_isolates_all_4_queue_targets() -> None:
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "energy",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://tier-activity-collect-test",
        }
    )
    deps = await build_worker_dependencies(settings)
    try:
        handlers = deps.all_activity_handlers()
        critical_names = [
            resolve_activity_name(fn)
            for fn in collect_activities_for_tier(handlers, ActivityQueueTarget.CRITICAL)
        ]
        default_names = [
            resolve_activity_name(fn)
            for fn in collect_activities_for_tier(handlers, ActivityQueueTarget.DEFAULT)
        ]
        batch_names = [
            resolve_activity_name(fn)
            for fn in collect_activities_for_tier(handlers, ActivityQueueTarget.BATCH)
        ]
        egress_names = [
            resolve_activity_name(fn)
            for fn in collect_activities_for_tier(handlers, ActivityQueueTarget.EGRESS)
        ]
        assert critical_names == [
            "platform.compile_notification",
            "platform.deliver_notification_channel",
        ]
        combined_critical = collect_activities_for_tier(
            deps.build_critical_activity_handlers(temporal_client=cast("Client", object())),
            ActivityQueueTarget.CRITICAL,
        )
        default_cell_workflow_catalog(("energy",)).validate_activities_for_tier(
            WorkflowTaskQueue.CRITICAL,
            combined_critical,
        )
        assert [resolve_activity_name(fn) for fn in combined_critical] == [
            "energy.process_outage_batch",
            "energy.sweep_overdue_open_outages",
            "platform.compile_notification",
            "platform.deliver_notification_channel",
        ]
        assert default_names == [
            "energy.check_parent_gem_link",
            "energy.dispatch_hes_command_chunk",
            "energy.evaluate_disconnect_window",
            "energy.execute_connection_entity_sync",
            "energy.execute_replay",
            "energy.finalize_disconnect_batch",
            "energy.finalize_extraction_job",
            "energy.init_disconnect_batch",
            "energy.plan_disconnect_dispatch",
            "energy.process_disconnect_signals_batch",
            "energy.resolve_and_plan_hes_slices",
            "energy.sync_meter_asset",
            "energy.sync_service_order",
            "energy.sync_work_order",
            "platform.compile_notification",
            "platform.deliver_notification_channel",
        ]
        assert batch_names == [
            "energy.deliver_consolidated_batches_to_mdm",
            "energy.deliver_silver_slice_to_mdm",
        ]
        assert egress_names == [
            "energy.dispatch_hes_command_chunk",
            "energy.dispatch_hes_extract_slice",
        ]
    finally:
        await deps.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_stream_consumer_loop_drains_batches_until_shutdown() -> None:
    shutdown = asyncio.Event()
    fatal: list[BaseException] = []
    consumer = _FakeBatchConsumer(
        [Result.ok(10), Result.ok(5)],
        on_drained=shutdown.set,
    )

    async def _on_fatal(exc: BaseException) -> None:
        fatal.append(exc)
        shutdown.set()

    await run_stream_consumer_loop(
        consumer,
        trigger_name="outage_telemetry",
        topic="energy.outages.realtime",
        group_id="test-group",
        shutdown_event=shutdown,
        on_fatal_error=_on_fatal,
        initial_backoff_seconds=0.001,
        max_backoff_seconds=0.005,
    )
    assert consumer.consume_calls == 2
    assert fatal == []


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_stream_consumer_loop_recovers_after_transient_error() -> None:
    shutdown = asyncio.Event()
    fatal: list[BaseException] = []
    consumer = _FakeBatchConsumer(
        [
            Result.fail(
                ValidationError(
                    code="KAFKA_CONSUME_FAILED",
                    message="transient broker hiccup",
                )
            ),
            Result.ok(3),
        ],
        on_drained=shutdown.set,
    )

    async def _on_fatal(exc: BaseException) -> None:
        fatal.append(exc)
        shutdown.set()

    await run_stream_consumer_loop(
        consumer,
        trigger_name="outage_telemetry",
        topic="energy.outages.realtime",
        group_id="test-group",
        shutdown_event=shutdown,
        on_fatal_error=_on_fatal,
        initial_backoff_seconds=0.001,
        max_backoff_seconds=0.005,
    )
    assert consumer.consume_calls == 2
    assert fatal == []


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_stream_consumer_loop_signals_fatal_error_when_unhealthy() -> None:
    shutdown = asyncio.Event()
    fatal: list[BaseException] = []
    consumer = _FakeBatchConsumer([], healthy=False)

    async def _on_fatal(exc: BaseException) -> None:
        fatal.append(exc)
        shutdown.set()

    await run_stream_consumer_loop(
        consumer,
        trigger_name="outage_telemetry",
        topic="energy.outages.realtime",
        group_id="test-group",
        shutdown_event=shutdown,
        on_fatal_error=_on_fatal,
    )
    assert consumer.consume_calls == 0
    assert len(fatal) == 1
    assert isinstance(fatal[0], RuntimeError)
