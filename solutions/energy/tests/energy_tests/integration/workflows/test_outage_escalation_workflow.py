"""Temporal time-skipping & Replayer determinism tests for Flow 2 (OutageEscalationSweepWorkflow)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from temporalio.testing import WorkflowEnvironment

from energy.entities.models import (
    InboundMeterEvent,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
)
from energy.workflows.activities import OutageEscalationActivities
from energy.workflows.contracts import OutageEscalationSweepInput
from energy.workflows.definitions import (
    ENERGY_PASSTHROUGH_MODULES,
    OutageEscalationSweepWorkflow,
)
from temporal import (
    WorkflowCatalog,
    WorkflowTaskQueue,
    build_critical_worker,
    replay_workflow_history_json,
)

from ._fakes import FakeOmsPublisher, InMemoryMeterEventRepo


@pytest.mark.narrow_integration
async def test_outage_escalation_sweep_workflow_processes_multiple_chunks() -> None:
    fixed_now = datetime(2026, 6, 1, 13, 0, tzinfo=UTC)
    old_ts = fixed_now - timedelta(minutes=20)
    meter_event_repo = InMemoryMeterEventRepo()
    await meter_event_repo.bulk_upsert(
        [
            MeterEvent.from_inbound(
                InboundMeterEvent(
                    external_event_id="ext-f1",
                    meter_serial="M1",
                    hes_vendor="landis_gyr",
                    detected_at_utc=old_ts,
                    event_category=MeterEventCategory.OUTAGE,
                    severity=MeterEventSeverity.FEEDER,
                    feeder_id="F1",
                )
            ).unwrap(),
            MeterEvent.from_inbound(
                InboundMeterEvent(
                    external_event_id="ext-f2",
                    meter_serial="M2",
                    hes_vendor="landis_gyr",
                    detected_at_utc=old_ts + timedelta(seconds=1),
                    event_category=MeterEventCategory.OUTAGE,
                    severity=MeterEventSeverity.FEEDER,
                    feeder_id="F1",
                )
            ).unwrap(),
            MeterEvent.from_inbound(
                InboundMeterEvent(
                    external_event_id="ext-s1",
                    meter_serial="M3",
                    hes_vendor="itron",
                    detected_at_utc=old_ts + timedelta(seconds=2),
                    event_category=MeterEventCategory.OUTAGE,
                    severity=MeterEventSeverity.SINGLE_METER,
                )
            ).unwrap(),
        ]
    )
    oms = FakeOmsPublisher()
    escalation_acts = OutageEscalationActivities(
        meter_event_repo=meter_event_repo,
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
