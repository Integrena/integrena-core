"""Temporal time-skipping & Replayer determinism tests for critical OutageBatchWorkflow."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from temporalio.testing import WorkflowEnvironment

from energy.entities.models import (
    GridTopology,
    HesVendor,
)
from energy.workflows.activities import OutageBatchActivities
from energy.workflows.contracts import UtilityTopic
from energy.workflows.definitions import (
    ENERGY_PASSTHROUGH_MODULES,
    OutageBatchWorkflow,
)
from temporal import (
    StreamBatchMessageDto,
    StreamBatchWorkflowInput,
    WorkflowCatalog,
    WorkflowTaskQueue,
    build_critical_worker,
    replay_workflow_history_json,
)

from ._fakes import (
    FakeOmsPublisher,
    InMemoryMeterAssetRepo,
    InMemoryMeterEventRepo,
    make_meter_asset,
)


def _valid_outage_bytes() -> bytes:
    return json.dumps(
        {
            "external_outage_id": "out-wf-100",
            "meter_serial": "M-100",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "FEEDER",
        }
    ).encode("utf-8")


@pytest.mark.narrow_integration
async def test_outage_batch_workflow_processes_valid_messages_rejecting_corrupt() -> None:
    asset_repo = InMemoryMeterAssetRepo(
        [make_meter_asset("M-100", HesVendor.LANDIS_GYR, "lg-1")],
        topologies=(
            GridTopology.create(
                service_point_code="SP-10",
                feeder_id="FDR-ALPHA",
                transformer_id="TX-10",
            ).unwrap(),
        ),
    )
    meter_event_repo = InMemoryMeterEventRepo()
    oms = FakeOmsPublisher()
    activities = OutageBatchActivities(
        meter_asset_repo=asset_repo,
        meter_event_repo=meter_event_repo,
        oms_publisher=oms,
    )
    catalog = WorkflowCatalog.from_workflows((OutageBatchWorkflow,))

    async with await WorkflowEnvironment.start_time_skipping() as env:
        worker = build_critical_worker(
            client=env.client,
            workflow_catalog=catalog,
            activity_handlers=(activities,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with worker:
            outcome = await env.client.execute_workflow(
                OutageBatchWorkflow.run,
                StreamBatchWorkflowInput(
                    batch_id="batch-wf-1",
                    source_topic=UtilityTopic.OUTAGES_REALTIME.value,
                    messages=(
                        StreamBatchMessageDto.from_raw(
                            topic=UtilityTopic.OUTAGES_REALTIME.value,
                            ack_token="0:1",
                            message_id="msg-1",
                            payload_bytes=_valid_outage_bytes(),
                            key="M-100",
                            partition=0,
                            offset=1,
                        ),
                        StreamBatchMessageDto.from_raw(
                            topic=UtilityTopic.OUTAGES_REALTIME.value,
                            ack_token="0:2",
                            message_id="msg-2",
                            payload_bytes=b"{bad-json",
                            key="M-BAD",
                            partition=0,
                            offset=2,
                        ),
                    ),
                ),
                id="outage-batch-wf-1",
                task_queue=WorkflowTaskQueue.CRITICAL.value,
            )

    assert outcome.received_count == 2
    assert outcome.processed_count == 1
    assert len(outcome.rejected_coordinates) == 1
    assert outcome.rejected_coordinates[0].ack_token == "0:2"
    assert "out-wf-100" in meter_event_repo.records
    assert oms.published[0][1] == "FDR-ALPHA"


@pytest.mark.narrow_integration
async def test_outage_batch_workflow_history_replays_deterministically() -> None:
    asset_repo = InMemoryMeterAssetRepo(
        [make_meter_asset("M-100", HesVendor.LANDIS_GYR, "lg-1")],
        topologies=(
            GridTopology.create(
                service_point_code="SP-10",
                feeder_id="FDR-ALPHA",
                transformer_id="TX-10",
            ).unwrap(),
        ),
    )
    meter_event_repo = InMemoryMeterEventRepo()
    oms = FakeOmsPublisher()
    activities = OutageBatchActivities(
        meter_asset_repo=asset_repo,
        meter_event_repo=meter_event_repo,
        oms_publisher=oms,
    )
    catalog = WorkflowCatalog.from_workflows((OutageBatchWorkflow,))
    wf_id = f"outage-batch-replay-{datetime(2026, 6, 1, 10, 0, tzinfo=UTC).timestamp()}"

    async with await WorkflowEnvironment.start_time_skipping() as env:
        worker = build_critical_worker(
            client=env.client,
            workflow_catalog=catalog,
            activity_handlers=(activities,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with worker:
            handle = await env.client.start_workflow(
                OutageBatchWorkflow.run,
                StreamBatchWorkflowInput(
                    batch_id="replay-sample",
                    source_topic=UtilityTopic.OUTAGES_REALTIME.value,
                    messages=(
                        StreamBatchMessageDto.from_raw(
                            topic=UtilityTopic.OUTAGES_REALTIME.value,
                            ack_token="0:99",
                            message_id="msg-replay-99",
                            payload_bytes=_valid_outage_bytes(),
                            key="M-100",
                            partition=0,
                            offset=99,
                        ),
                    ),
                ),
                id=wf_id,
                task_queue=WorkflowTaskQueue.CRITICAL.value,
            )
            direct_outcome = await handle.result()
            assert direct_outcome.processed_count == 1
            history_json = (await handle.fetch_history()).to_json()

    replay_res = await replay_workflow_history_json(
        workflows=(OutageBatchWorkflow,),
        workflow_id=wf_id,
        history_json=history_json,
        passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
    )
    assert replay_res.is_ok, replay_res.unwrap_err()
