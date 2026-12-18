"""Temporal workflow integration tests for remote disconnect dispatch & callback modes."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from temporalio.testing import WorkflowEnvironment

from audit import RawEventStatus
from energy.entities.models import (
    CommandResponseMode,
    CommandTransport,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandBatchStatus,
    DeviceCommandType,
    HesDispatchMode,
)
from energy.logic.rules import MeterBillingStatusSnapshot
from energy.workflows.contracts import (
    HesCommandResultSignal,
    RemoteDisconnectBatchInput,
)
from energy.workflows.definitions import (
    ENERGY_PASSTHROUGH_MODULES,
    RemoteDisconnectBatchWorkflow,
)
from temporal import (
    WorkflowCatalog,
    WorkflowTaskQueue,
    replay_workflow_history_json,
)

from ._fakes import InMemoryMeterAssetRepo
from ._remote_disconnect_harness import (
    FakeCisBillingPort,
    FakeHesCommandPort,
    FakeMdmCallbackPort,
    build_disconnect_activities,
    make_asset,
    make_binding,
    open_policy,
    run_disconnect_workers,
)
from ._remote_disconnect_repos import (
    InMemoryDeviceCommandRepo,
    InMemoryHesBindingRepo,
    InMemoryPolicyRepo,
    InMemoryRawEventRepo,
)


@pytest.mark.narrow_integration
async def test_sync_rest_hes_completes_with_aggregated_callback() -> None:
    raw_repo = InMemoryRawEventRepo()
    now_wall = datetime.now(UTC) - timedelta(minutes=5)
    raw_repo.seed_json(
        "ig_raw_sync_1",
        {
            "batch_id": "MDM-SYNC-1",
            "source_system": "oracle_mdm",
            "response_mode": "AGGREGATED_FINAL",
            "callback_transport": "WEBHOOK",
            "callback_target": "https://mdm.example.com/cb",
            "commands": [
                {"external_command_id": "C-1", "meter_serial": "M-1", "account_number": "A-1"},
                {"external_command_id": "C-2", "meter_serial": "M-2", "account_number": "A-2"},
            ],
        },
        received_at=now_wall,
    )
    hes_port = FakeHesCommandPort(mode=HesDispatchMode.SYNC_TERMINAL)
    cis_port = FakeCisBillingPort(
        {
            "A-1": MeterBillingStatusSnapshot(account_number="A-1", is_paid_in_full=False),
            "A-2": MeterBillingStatusSnapshot(account_number="A-2", is_paid_in_full=False),
        }
    )
    mdm_cb = FakeMdmCallbackPort()
    activities = build_disconnect_activities(
        raw_event_repo=raw_repo,
        meter_asset_repo=InMemoryMeterAssetRepo([make_asset("M-1"), make_asset("M-2")]),
        meter_hes_binding_repo=InMemoryHesBindingRepo([make_binding("M-1"), make_binding("M-2")]),
        hes_command_port=hes_port,
        cis_billing_port=cis_port,
        mdm_callback_port=mdm_cb,
    )
    catalog = WorkflowCatalog.from_workflows((RemoteDisconnectBatchWorkflow,))

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        run_disconnect_workers(env.client, catalog, activities),
    ):
        handle = await env.client.start_workflow(
            RemoteDisconnectBatchWorkflow.run,
            RemoteDisconnectBatchInput(
                raw_event_id="ig_raw_sync_1",
                correlation_id="cor-sync-1",
            ),
            id="disconnect-sync-wf-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )
        outcome = await handle.result()
        history_json = (await handle.fetch_history()).to_json()

    assert outcome.status == DeviceCommandBatchStatus.COMPLETED.value
    assert outcome.succeeded_count == 2
    assert outcome.callback_delivered is True
    assert len(mdm_cb.deliveries) == 1
    assert mdm_cb.deliveries[0][0] == "AGGREGATED_FINAL"
    assert raw_repo.events["ig_raw_sync_1"].status is RawEventStatus.NORMALIZED

    replay_res = await replay_workflow_history_json(
        workflows=(RemoteDisconnectBatchWorkflow,),
        workflow_id="disconnect-sync-wf-1",
        history_json=history_json,
        passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
    )
    assert replay_res.is_ok


@pytest.mark.narrow_integration
async def test_async_hes_signals_stream_callbacks_to_mdm() -> None:
    raw_repo = InMemoryRawEventRepo()
    now_wall = datetime.now(UTC) - timedelta(minutes=5)
    raw_repo.seed_json(
        "ig_raw_async_1",
        {
            "batch_id": "MDM-ASYNC-1",
            "source_system": "oracle_mdm",
            "response_mode": "STREAMING",
            "callback_transport": "KAFKA",
            "callback_target": "energy.mdm.callbacks",
            "commands": [
                {"external_command_id": "CA-1", "meter_serial": "MA-1", "account_number": "AA-1"},
                {"external_command_id": "CA-2", "meter_serial": "MA-2", "account_number": "AA-2"},
            ],
        },
        received_at=now_wall,
    )
    hes_port = FakeHesCommandPort(
        mode=HesDispatchMode.ASYNC_ACCEPTED,
        transport=CommandTransport.KAFKA,
    )
    cis_port = FakeCisBillingPort(
        {
            "AA-1": MeterBillingStatusSnapshot(account_number="AA-1", is_paid_in_full=False),
            "AA-2": MeterBillingStatusSnapshot(account_number="AA-2", is_paid_in_full=False),
        }
    )
    mdm_cb = FakeMdmCallbackPort()
    activities = build_disconnect_activities(
        raw_event_repo=raw_repo,
        meter_asset_repo=InMemoryMeterAssetRepo([make_asset("MA-1"), make_asset("MA-2")]),
        meter_hes_binding_repo=InMemoryHesBindingRepo([make_binding("MA-1"), make_binding("MA-2")]),
        hes_command_port=hes_port,
        cis_billing_port=cis_port,
        mdm_callback_port=mdm_cb,
    )
    catalog = WorkflowCatalog.from_workflows((RemoteDisconnectBatchWorkflow,))

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        run_disconnect_workers(env.client, catalog, activities),
    ):
        handle = await env.client.start_workflow(
            RemoteDisconnectBatchWorkflow.run,
            RemoteDisconnectBatchInput(
                raw_event_id="ig_raw_async_1",
                correlation_id="cor-async-1",
                source_transport="KAFKA",
            ),
            id="disconnect-async-wf-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )
        for _ in range(50):
            progress = await handle.query(RemoteDisconnectBatchWorkflow.get_progress)
            if progress.phase == "AWAITING_CALLBACKS":
                break
            await asyncio.sleep(0.05)
        else:
            pytest.fail("Workflow did not reach AWAITING_CALLBACKS within poll window")

        await handle.signal(
            RemoteDisconnectBatchWorkflow.on_hes_command_result,
            HesCommandResultSignal(
                hes_vendor="landis_gyr",
                hes_command_id="hes-async-MA-1",
                status="SUCCEEDED",
                detail="Opened",
            ),
        )
        await handle.signal(
            RemoteDisconnectBatchWorkflow.on_hes_command_result,
            HesCommandResultSignal(
                hes_vendor="landis_gyr",
                hes_command_id="hes-async-MA-2",
                status="FAILED",
                reason_code="FAILED_RELAY_FAULT",
                detail="Contactor stuck",
            ),
        )
        outcome = await handle.result()

    assert outcome.status == DeviceCommandBatchStatus.PARTIAL.value
    assert outcome.succeeded_count == 1
    assert outcome.failed_count == 1
    event_kinds = [ek for ek, _, _ in mdm_cb.deliveries]
    assert event_kinds.count("COMMAND_RESULT") == 2
    assert event_kinds[-1] == "BATCH_COMPLETED"


@pytest.mark.narrow_integration
async def test_continue_as_new_resumes_awaiting_async_signals() -> None:
    cmd_repo = InMemoryDeviceCommandRepo()
    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-CAN-RESUME",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=4),
        total_count=1,
        now_utc=now,
    ).unwrap()
    (await cmd_repo.save_batch(batch)).unwrap()
    cmd = DeviceCommand.create(
        batch_id=batch.id,
        external_command_id="EXT-RES-1",
        meter_serial="M-RES-1",
        expires_at_utc=now + timedelta(hours=4),
    ).unwrap()
    dispatched = cmd.mark_dispatched_async(
        hes_vendor="landis_gyr",
        hes_connection_id=None,
        hes_transport=CommandTransport.REST,
        hes_device_id="DEV-RES-1",
        hes_command_id="hes-res-1",
        hes_delivery_ledger_id=None,
        dispatched_at_utc=now,
    ).unwrap()
    (await cmd_repo.save_commands((dispatched,))).unwrap()

    activities = build_disconnect_activities(
        policy_repo=InMemoryPolicyRepo(open_policy(require_payment_recheck=False)),
        command_repo=cmd_repo,
    )
    catalog = WorkflowCatalog.from_workflows((RemoteDisconnectBatchWorkflow,))

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        run_disconnect_workers(env.client, catalog, activities),
    ):
        outcome = await env.client.execute_workflow(
            RemoteDisconnectBatchWorkflow.run,
            RemoteDisconnectBatchInput(
                raw_event_id="",
                correlation_id="cor-resume-1",
                batch_id=batch.id,
                pending_async_count=1,
                expires_at_utc=batch.expires_at_utc,
                dispatched_phase_complete=True,
                hes_signals_backlog=(
                    HesCommandResultSignal(
                        command_id=dispatched.id,
                        status="SUCCEEDED",
                        detail="Confirmed after continue-as-new",
                    ),
                ),
            ),
            id="disconnect-resume-wf-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )

    assert outcome.status == DeviceCommandBatchStatus.COMPLETED.value
    assert outcome.succeeded_count == 1
