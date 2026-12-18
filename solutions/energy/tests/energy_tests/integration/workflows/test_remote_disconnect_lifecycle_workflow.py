"""Temporal workflow integration tests for remote disconnect window, cancel & expiry lifecycle."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from temporalio.testing import WorkflowEnvironment

from energy.entities.models import (
    CalendarEventKind,
    DeviceCommandBatchStatus,
    DisconnectReasonCode,
    HappyHourBlackout,
    HesDispatchMode,
    UtilityCalendarEvent,
)
from energy.workflows.contracts import (
    CancelDisconnectBatchSignal,
    PaymentClearedSignal,
    RemoteDisconnectBatchInput,
)
from energy.workflows.definitions import RemoteDisconnectBatchWorkflow
from temporal import WorkflowCatalog, WorkflowTaskQueue

from ._fakes import InMemoryMeterAssetRepo
from ._remote_disconnect_harness import (
    FakeHesCommandPort,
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
async def test_happy_hour_deferral_skips_meter_on_payment_cleared_signal() -> None:
    async with await WorkflowEnvironment.start_time_skipping() as env:
        wf_now = await env.get_current_time()
        # Advance out of late-night midnight boundary so a 35-minute local Happy Hour never wraps.
        if wf_now.hour == 23 or (wf_now.hour == 0 and wf_now.minute < 10):
            await env.sleep(timedelta(hours=2))
            wf_now = await env.get_current_time()
        hh_start = (wf_now - timedelta(minutes=5)).strftime("%H:%M")
        hh_end = (wf_now + timedelta(minutes=30)).strftime("%H:%M")
        policy = open_policy(
            happy_hours=(
                HappyHourBlackout.create(
                    start_local=hh_start,
                    end_local=hh_end,
                    label="Peak Happy Hour",
                ).unwrap(),
            ),
            require_payment_recheck=False,
        )
        raw_repo = InMemoryRawEventRepo()
        raw_repo.seed_json(
            "ig_raw_hh_1",
            {
                "batch_id": "MDM-HH-1",
                "source_system": "oracle_mdm",
                "callback_target": "https://mdm.example.com/cb",
                "commands": [
                    {
                        "external_command_id": "H-1",
                        "meter_serial": "MH-1",
                        "account_number": "AH-1",
                    },
                    {
                        "external_command_id": "H-2",
                        "meter_serial": "MH-2",
                        "account_number": "AH-2",
                    },
                ],
            },
            received_at=wf_now - timedelta(minutes=1),
        )
        hes_port = FakeHesCommandPort(mode=HesDispatchMode.SYNC_TERMINAL)
        activities = build_disconnect_activities(
            policy_repo=InMemoryPolicyRepo(policy),
            raw_event_repo=raw_repo,
            meter_asset_repo=InMemoryMeterAssetRepo([make_asset("MH-1"), make_asset("MH-2")]),
            meter_hes_binding_repo=InMemoryHesBindingRepo(
                [make_binding("MH-1"), make_binding("MH-2")]
            ),
            hes_command_port=hes_port,
        )
        catalog = WorkflowCatalog.from_workflows((RemoteDisconnectBatchWorkflow,))
        async with run_disconnect_workers(env.client, catalog, activities):
            handle = await env.client.start_workflow(
                RemoteDisconnectBatchWorkflow.run,
                RemoteDisconnectBatchInput(
                    raw_event_id="ig_raw_hh_1",
                    correlation_id="cor-hh-1",
                ),
                id="disconnect-hh-wf-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            for _ in range(50):
                progress = await handle.query(RemoteDisconnectBatchWorkflow.get_progress)
                if progress.phase == "WAITING_WINDOW" and progress.next_window_open_utc is not None:
                    break
                await asyncio.sleep(0.05)
            else:
                pytest.fail("Workflow did not enter WAITING_WINDOW during Happy Hour blackout")
            await handle.signal(
                RemoteDisconnectBatchWorkflow.on_payment_cleared,
                PaymentClearedSignal(account_number="AH-1", payment_reference="PAY-999"),
            )
            outcome = await handle.result()

    assert outcome.status == DeviceCommandBatchStatus.COMPLETED.value
    assert outcome.skipped_count == 1
    assert outcome.succeeded_count == 1
    assert [c.meter_serial for c in hes_port.dispatched] == ["MH-2"]


@pytest.mark.narrow_integration
async def test_ttl_expiry_invokes_best_effort_hes_cancellation() -> None:
    raw_repo = InMemoryRawEventRepo()
    now_wall = datetime.now(UTC) - timedelta(minutes=1)
    raw_repo.seed_json(
        "ig_raw_ttl_1",
        {
            "batch_id": "MDM-TTL-1",
            "source_system": "oracle_mdm",
            "callback_target": "https://mdm.example.com/cb",
            "commands": [
                {"external_command_id": "T-1", "meter_serial": "MT-1", "account_number": "AT-1"},
            ],
        },
        received_at=now_wall,
    )
    hes_port = FakeHesCommandPort(mode=HesDispatchMode.ASYNC_ACCEPTED)
    activities = build_disconnect_activities(
        policy_repo=InMemoryPolicyRepo(open_policy(require_payment_recheck=False)),
        raw_event_repo=raw_repo,
        meter_asset_repo=InMemoryMeterAssetRepo([make_asset("MT-1")]),
        meter_hes_binding_repo=InMemoryHesBindingRepo([make_binding("MT-1")]),
        hes_command_port=hes_port,
    )
    catalog = WorkflowCatalog.from_workflows((RemoteDisconnectBatchWorkflow,))

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        run_disconnect_workers(env.client, catalog, activities),
    ):
        outcome = await env.client.execute_workflow(
            RemoteDisconnectBatchWorkflow.run,
            RemoteDisconnectBatchInput(
                raw_event_id="ig_raw_ttl_1",
                correlation_id="cor-ttl-1",
            ),
            id="disconnect-ttl-wf-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )

    assert outcome.status == DeviceCommandBatchStatus.EXPIRED.value
    assert outcome.expired_count == 1
    assert len(hes_port.cancelled) == 1


@pytest.mark.narrow_integration
async def test_operator_cancel_signal_terminates_in_flight_batch() -> None:
    raw_repo = InMemoryRawEventRepo()
    raw_repo.seed_json(
        "ig_raw_can_1",
        {
            "batch_id": "MDM-CAN-1",
            "source_system": "oracle_mdm",
            "callback_target": "https://mdm.example.com/cb",
            "commands": [
                {"external_command_id": "X-1", "meter_serial": "MX-1", "account_number": "AX-1"},
            ],
        },
        received_at=datetime.now(UTC) - timedelta(minutes=1),
    )
    hes_port = FakeHesCommandPort(mode=HesDispatchMode.ASYNC_ACCEPTED)
    activities = build_disconnect_activities(
        policy_repo=InMemoryPolicyRepo(open_policy(require_payment_recheck=False)),
        raw_event_repo=raw_repo,
        meter_asset_repo=InMemoryMeterAssetRepo([make_asset("MX-1")]),
        meter_hes_binding_repo=InMemoryHesBindingRepo([make_binding("MX-1")]),
        hes_command_port=hes_port,
    )
    catalog = WorkflowCatalog.from_workflows((RemoteDisconnectBatchWorkflow,))

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        run_disconnect_workers(env.client, catalog, activities),
    ):
        handle = await env.client.start_workflow(
            RemoteDisconnectBatchWorkflow.run,
            RemoteDisconnectBatchInput(
                raw_event_id="ig_raw_can_1",
                correlation_id="cor-can-1",
            ),
            id="disconnect-can-wf-1",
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
            RemoteDisconnectBatchWorkflow.on_cancel_batch,
            CancelDisconnectBatchSignal(reason="Storm warning issued"),
        )
        outcome = await handle.result()

    assert outcome.status == DeviceCommandBatchStatus.CANCELLED.value
    assert outcome.cancelled_count == 1
    assert len(hes_port.cancelled) == 1


@pytest.mark.narrow_integration
async def test_expired_before_window_marks_batch_expired() -> None:
    async with await WorkflowEnvironment.start_time_skipping() as env:
        wf_now = await env.get_current_time()
        holiday_today = UtilityCalendarEvent.create(
            event_date=wf_now.date(),
            kind=CalendarEventKind.PUBLIC_HOLIDAY,
            name="National Holiday",
        ).unwrap()
        holiday_tomorrow = UtilityCalendarEvent.create(
            event_date=wf_now.date() + timedelta(days=1),
            kind=CalendarEventKind.PUBLIC_HOLIDAY,
            name="National Holiday Day 2",
        ).unwrap()
        policy_repo = InMemoryPolicyRepo(
            open_policy(require_payment_recheck=False),
            events=(holiday_today, holiday_tomorrow),
        )
        cmd_repo = InMemoryDeviceCommandRepo()
        raw_repo = InMemoryRawEventRepo()
        raw_repo.seed_json(
            "ig_raw_hol_1",
            {
                "batch_id": "MDM-HOL-1",
                "source_system": "oracle_mdm",
                "callback_target": "https://mdm.example.com/cb",
                "expires_at_utc": (wf_now + timedelta(hours=2)).isoformat(),
                "commands": [
                    {
                        "external_command_id": "HL-1",
                        "meter_serial": "M-HL-1",
                        "account_number": "A-HL-1",
                    },
                ],
            },
            received_at=wf_now - timedelta(minutes=1),
        )
        activities = build_disconnect_activities(
            policy_repo=policy_repo,
            command_repo=cmd_repo,
            raw_event_repo=raw_repo,
            meter_asset_repo=InMemoryMeterAssetRepo([make_asset("M-HL-1")]),
            meter_hes_binding_repo=InMemoryHesBindingRepo([make_binding("M-HL-1")]),
        )
        catalog = WorkflowCatalog.from_workflows((RemoteDisconnectBatchWorkflow,))
        async with run_disconnect_workers(env.client, catalog, activities):
            outcome = await env.client.execute_workflow(
                RemoteDisconnectBatchWorkflow.run,
                RemoteDisconnectBatchInput(
                    raw_event_id="ig_raw_hol_1",
                    correlation_id="cor-hol-1",
                ),
                id="disconnect-hol-wf-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )

    assert outcome.status == DeviceCommandBatchStatus.EXPIRED.value
    assert outcome.expired_count == 1
    cmd = next(iter(cmd_repo.commands.values()))
    assert cmd.outcome_reason_code is DisconnectReasonCode.EXPIRED_BEFORE_WINDOW
