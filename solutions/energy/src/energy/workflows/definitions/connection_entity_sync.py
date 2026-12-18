"""Deterministic Temporal workflow for self-service Connection Entity Sync (manual, scheduled, webhook)."""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow

from energy.workflows.contracts import (
    ConnectionEntitySyncInput,
    ConnectionEntitySyncOutcomeDto,
)
from temporal.contracts import WorkflowTaskQueue
from temporal.errors import build_activity_retry_policy
from temporal.registry import workflow_tier

_ACTIVITY_EXECUTE_CONNECTION_ENTITY_SYNC = "energy.execute_connection_entity_sync"


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(_ACTIVITY_EXECUTE_CONNECTION_ENTITY_SYNC,),
)
@workflow.defn(name="energy.ConnectionEntitySyncWorkflow")
class ConnectionEntitySyncWorkflow:
    """Durable workflow executing connection entity pulls or webhook ingestion into canonical tables."""

    @workflow.run
    async def run(self, cmd: ConnectionEntitySyncInput) -> ConnectionEntitySyncOutcomeDto:
        outcome: ConnectionEntitySyncOutcomeDto = await workflow.execute_activity(
            _ACTIVITY_EXECUTE_CONNECTION_ENTITY_SYNC,
            cmd,
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(minutes=10),
            schedule_to_close_timeout=timedelta(minutes=30),
            heartbeat_timeout=timedelta(minutes=2),
            retry_policy=build_activity_retry_policy(maximum_attempts=0),
            result_type=ConnectionEntitySyncOutcomeDto,
        )
        return outcome
