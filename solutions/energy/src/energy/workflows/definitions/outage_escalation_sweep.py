"""Deterministic Temporal scheduled workflow for Feeder/Transformer overdue outage escalation."""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow

from energy.workflows.contracts import (
    ACTIVITY_SWEEP_OVERDUE_OPEN_OUTAGES,
    OutageEscalationChunkResult,
    OutageEscalationSweepInput,
    OutageEscalationSweepSummary,
)
from temporal.contracts import WorkflowTaskQueue
from temporal.errors import build_activity_retry_policy
from temporal.registry import workflow_tier


@workflow_tier(
    WorkflowTaskQueue.CRITICAL,
    required_activities=(ACTIVITY_SWEEP_OVERDUE_OPEN_OUTAGES,),
)
@workflow.defn(name="energy.OutageEscalationSweepWorkflow")
class OutageEscalationSweepWorkflow:
    """Periodic Feeder/Transformer outage escalation sweep (zero per-meter sleeping timers)."""

    @workflow.run
    async def run(self, cmd: OutageEscalationSweepInput) -> OutageEscalationSweepSummary:
        total_claimed = 0
        total_feeder_groups = 0
        total_single_outages = 0
        chunks_executed = 0
        has_more = False
        # Strictly shorter than cmd.lease_seconds so a lease cannot expire mid-activity.
        activity_timeout_s = max(5, min(90, cmd.lease_seconds - 5))
        heartbeat_timeout_s = max(5, min(30, activity_timeout_s))

        for _ in range(cmd.max_chunks_per_run):
            chunk: OutageEscalationChunkResult = await workflow.execute_activity(
                ACTIVITY_SWEEP_OVERDUE_OPEN_OUTAGES,
                cmd,
                task_queue=WorkflowTaskQueue.CRITICAL.value,
                start_to_close_timeout=timedelta(seconds=activity_timeout_s),
                heartbeat_timeout=timedelta(seconds=heartbeat_timeout_s),
                retry_policy=build_activity_retry_policy(maximum_attempts=3),
                result_type=OutageEscalationChunkResult,
            )
            chunks_executed += 1
            total_claimed += chunk.claimed_count
            total_feeder_groups += chunk.feeder_groups_escalated
            total_single_outages += chunk.single_outages_escalated
            if chunk.claimed_count == 0 or chunk.claimed_count < cmd.batch_limit:
                has_more = False
                break
            has_more = True

        return OutageEscalationSweepSummary(
            total_claimed=total_claimed,
            total_feeder_groups=total_feeder_groups,
            total_single_outages=total_single_outages,
            chunks_executed=chunks_executed,
            has_more=has_more,
        )
