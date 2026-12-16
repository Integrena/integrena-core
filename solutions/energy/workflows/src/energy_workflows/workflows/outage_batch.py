"""Deterministic Critical-tier Temporal workflow for micro-batched outage telemetry."""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow

from energy_workflows.contracts import (
    ACTIVITY_PROCESS_OUTAGE_BATCH,
    DEFAULT_OUTAGE_CONSUMER_GROUP,
    OUTAGE_TELEMETRY_TRIGGER_NAME,
    UtilityTopic,
)
from temporal.contracts import (
    StreamBatchWorkflowInput,
    StreamBatchWorkflowOutcome,
    WorkflowTaskQueue,
)
from temporal.errors import build_activity_retry_policy
from temporal.registry import stream_trigger, workflow_tier


@stream_trigger(
    trigger_name=OUTAGE_TELEMETRY_TRIGGER_NAME,
    topic=UtilityTopic.OUTAGES_REALTIME.value,
    consumer_group=DEFAULT_OUTAGE_CONSUMER_GROUP,
)
@workflow_tier(
    WorkflowTaskQueue.CRITICAL,
    required_activities=(ACTIVITY_PROCESS_OUTAGE_BATCH,),
)
@workflow.defn(name="energy.OutageBatchWorkflow")
class OutageBatchWorkflow:
    """Critical-lane durable Temporal workflow executing micro-batched outage telemetry ingestion."""

    @workflow.run
    async def run(self, cmd: StreamBatchWorkflowInput) -> StreamBatchWorkflowOutcome:
        outcome: StreamBatchWorkflowOutcome = await workflow.execute_activity(
            ACTIVITY_PROCESS_OUTAGE_BATCH,
            cmd,
            task_queue=WorkflowTaskQueue.CRITICAL.value,
            start_to_close_timeout=timedelta(seconds=30),
            heartbeat_timeout=timedelta(seconds=10),
            retry_policy=build_activity_retry_policy(
                initial_interval_seconds=0.5,
                maximum_interval_seconds=10.0,
                maximum_attempts=3,
            ),
            result_type=StreamBatchWorkflowOutcome,
        )
        return outcome
