"""Temporal time-skipping & Replayer determinism tests for Flow 2 (OutageEscalationSweepWorkflow)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from temporalio.testing import WorkflowEnvironment

from energy_canonical import (
    OutageEvent,
    OutageRecord,
    OutageSeverity,
)
from energy_workflows.activities import OutageEscalationActivities
from energy_workflows.contracts import OutageEscalationSweepInput
from energy_workflows.workflows import (
    ENERGY_PASSTHROUGH_MODULES,
    OutageEscalationSweepWorkflow,
)
from temporal import (
    WorkflowCatalog,
    WorkflowTaskQueue,
    build_critical_worker,
    replay_workflow_history_json,
)

from .._fakes import FakeOmsPublisher, InMemoryOutageRepo


@pytest.mark.narrow_integration
async def test_outage_escalation_sweep_workflow_processes_multiple_chunks() -> None:
    fixed_now = datetime(2026, 6, 1, 13, 0, tzinfo=UTC)
    old_ts = fixed_now - timedelta(minutes=20)
    outage_repo = InMemoryOutageRepo()
    await outage_repo.bulk_upsert(
        [
            OutageRecord.open_from_event(
                OutageEvent(
                    "ext-f1", "M1", "landis_gyr", old_ts, OutageSeverity.FEEDER, feeder_id="F1"
                )
            ),
            OutageRecord.open_from_event(
                OutageEvent(
                    "ext-f2",
                    "M2",
                    "landis_gyr",
                    old_ts + timedelta(seconds=1),
                    OutageSeverity.FEEDER,
                    feeder_id="F1",
                )
            ),
            OutageRecord.open_from_event(
                OutageEvent(
                    "ext-s1",
                    "M3",
                    "itron",
                    old_ts + timedelta(seconds=2),
                    OutageSeverity.SINGLE_METER,
                )
            ),
        ]
    )
    oms = FakeOmsPublisher()
    escalation_acts = OutageEscalationActivities(
        outage_repo=outage_repo,
        oms_publisher=oms,
        clock=lambda: fixed_now,
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        worker = build_critical_worker(
            client=env.client,
            activity_handlers=(escalation_acts,),
            workflow_catalog=WorkflowCatalog.from_workflows((OutageEscalationSweepWorkflow,)),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with worker:
            handle = await env.client.start_workflow(
                OutageEscalationSweepWorkflow.run,
                OutageEscalationSweepInput(
                    escalation_threshold_seconds=300,
                    batch_limit=2,
                    max_chunks_per_run=5,
                ),
                id="outage-sweep-test-1",
                task_queue=WorkflowTaskQueue.CRITICAL.value,
            )
            summary = await handle.result()
            assert summary.total_claimed == 3
            assert summary.chunks_executed == 2
            assert summary.total_feeder_groups == 1
            assert summary.total_single_outages == 1

            history = await handle.fetch_history()
            replay_res = await replay_workflow_history_json(
                workflows=(OutageEscalationSweepWorkflow,),
                workflow_id="outage-sweep-test-1",
                history_json=history.to_json(),
                passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
            )
            assert replay_res.is_ok
