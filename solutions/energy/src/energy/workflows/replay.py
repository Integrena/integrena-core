"""Deterministic Temporal workflow for audited Stage 0-3 pipeline replays."""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow

from energy.contracts import (
    ReplayWorkflowInput,
    ReplayWorkflowOutcomeDto,
)
from temporal.contracts import WorkflowTaskQueue
from temporal.errors import build_activity_retry_policy

_ACTIVITY_EXECUTE_REPLAY = "energy.execute_replay"


@workflow.defn(name="energy.ReplayWorkflow")
class ReplayWorkflow:
    """Durable workflow executing real Stage 0-3 replays across HES, Bronze, Quarantine, and Egress."""

    @workflow.run
    async def run(self, cmd: ReplayWorkflowInput) -> ReplayWorkflowOutcomeDto:
        outcome: ReplayWorkflowOutcomeDto = await workflow.execute_activity(
            _ACTIVITY_EXECUTE_REPLAY,
            cmd,
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(minutes=5),
            retry_policy=build_activity_retry_policy(maximum_attempts=3),
            result_type=ReplayWorkflowOutcomeDto,
        )
        return outcome
