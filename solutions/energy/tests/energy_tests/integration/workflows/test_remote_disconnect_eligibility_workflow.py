"""Temporal workflow integration tests for remote disconnect eligibility screening."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from temporalio.testing import WorkflowEnvironment

from energy.entities.models import (
    CalendarEventKind,
    Consumer,
    DisconnectReasonCode,
    GridTopology,
    HesDispatchMode,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
    MeterLifecycleStatus,
    UtilityCalendarEvent,
)
from energy.logic.rules import MeterBillingStatusSnapshot
from energy.workflows.contracts import RemoteDisconnectBatchInput
from energy.workflows.definitions import RemoteDisconnectBatchWorkflow
from temporal import WorkflowCatalog, WorkflowTaskQueue

from ._fakes import InMemoryMeterAssetRepo, InMemoryMeterEventRepo
from ._remote_disconnect_harness import (
    FakeCisBillingPort,
    FakeHesCommandPort,
    build_disconnect_activities,
    make_asset,
    make_binding,
    open_policy,
    run_disconnect_workers,
)
from ._remote_disconnect_repos import (
    InMemoryConsumerRepo,
    InMemoryDeviceCommandRepo,
    InMemoryHesBindingRepo,
    InMemoryPolicyRepo,
    InMemoryRawEventRepo,
)


@pytest.mark.narrow_integration
async def test_eligibility_screening_enforces_safety_outage_moratorium_cis_rules() -> None:
    today_utc = datetime.now(UTC).date()
    moratorium = UtilityCalendarEvent.create(
        event_date=today_utc,
        kind=CalendarEventKind.WEATHER_MORATORIUM,
        name="Heatwave Feeder Moratorium",
        scope_feeder_id="FDR-HOT",
    ).unwrap()
    policy_repo = InMemoryPolicyRepo(
        open_policy(require_payment_recheck=True),
        events=(moratorium,),
    )
    cmd_repo = InMemoryDeviceCommandRepo()
    raw_repo = InMemoryRawEventRepo()
    raw_repo.seed_json(
        "ig_raw_elig_1",
        {
            "batch_id": "MDM-ELIG-1",
            "source_system": "oracle_mdm",
            "callback_target": "https://mdm.example.com/cb",
            "commands": [
                {
                    "external_command_id": "E-LIFE",
                    "meter_serial": "M-LIFE",
                    "account_number": "A-LIFE",
                },
                {
                    "external_command_id": "E-CRIT",
                    "meter_serial": "M-CRIT",
                    "account_number": "A-CRIT",
                },
                {
                    "external_command_id": "E-MOR",
                    "meter_serial": "M-MOR",
                    "account_number": "A-MOR",
                },
                {
                    "external_command_id": "E-OUT",
                    "meter_serial": "M-OUT",
                    "account_number": "A-OUT",
                },
                {
                    "external_command_id": "E-NORELAY",
                    "meter_serial": "M-NORELAY",
                    "account_number": "A-NORELAY",
                },
                {
                    "external_command_id": "E-NOBIND",
                    "meter_serial": "M-NOBIND",
                    "account_number": "A-NOBIND",
                },
                {
                    "external_command_id": "E-DISC",
                    "meter_serial": "M-DISC",
                    "account_number": "A-DISC",
                },
                {
                    "external_command_id": "E-PAID",
                    "meter_serial": "M-PAID",
                    "account_number": "A-PAID",
                },
                {
                    "external_command_id": "E-CISFAIL",
                    "meter_serial": "M-CISFAIL",
                    "account_number": "A-CISFAIL",
                },
            ],
        },
        received_at=datetime.now(UTC) - timedelta(minutes=1),
    )
    meter_event_repo = InMemoryMeterEventRepo()
    (
        await meter_event_repo.bulk_upsert(
            (
                MeterEvent(
                    id="ig_mev_1",
                    external_event_id="ext-out-1",
                    meter_serial="M-OUT",
                    hes_vendor="landis_gyr",
                    event_category=MeterEventCategory.OUTAGE,
                    severity=MeterEventSeverity.SINGLE_METER,
                    status=MeterEventStatus.OPEN,
                    detected_at_utc=datetime.now(UTC),
                ),
            )
        )
    ).unwrap()
    asset_repo = InMemoryMeterAssetRepo(
        [
            make_asset("M-LIFE", sp_code="SP-LIFE"),
            make_asset("M-CRIT", sp_code="SP-CRIT"),
            make_asset("M-MOR", sp_code="SP-MOR"),
            make_asset("M-OUT", sp_code="SP-OUT"),
            make_asset("M-NORELAY", sp_code="SP-NORELAY", has_relay=False),
            make_asset("M-NOBIND", sp_code="SP-NOBIND"),
            make_asset("M-DISC", sp_code="SP-DISC", status=MeterLifecycleStatus.DISCONNECTED),
            make_asset("M-PAID", sp_code="SP-PAID"),
            make_asset("M-CISFAIL", sp_code="SP-CISFAIL"),
        ],
        topologies=(
            GridTopology.create(
                service_point_code="SP-MOR",
                feeder_id="FDR-HOT",
                transformer_id="TX-HOT",
            ).unwrap(),
        ),
    )
    consumer_repo = InMemoryConsumerRepo(
        [
            Consumer.create(
                account_number="A-LIFE",
                full_name="Medical Customer",
                is_life_support=True,
            ).unwrap(),
            Consumer.create(
                account_number="A-CRIT",
                full_name="Hospital",
                is_critical_infrastructure=True,
            ).unwrap(),
        ]
    )
    cis_port = FakeCisBillingPort(
        {
            "A-OUT": MeterBillingStatusSnapshot(account_number="A-OUT", is_paid_in_full=False),
            "A-NORELAY": MeterBillingStatusSnapshot(
                account_number="A-NORELAY", is_paid_in_full=False
            ),
            "A-NOBIND": MeterBillingStatusSnapshot(
                account_number="A-NOBIND", is_paid_in_full=False
            ),
            "A-DISC": MeterBillingStatusSnapshot(account_number="A-DISC", is_paid_in_full=False),
            "A-PAID": MeterBillingStatusSnapshot(account_number="A-PAID", is_paid_in_full=True),
            # A-CISFAIL omitted intentionally to exercise fail-closed FAILED_CIS_UNAVAILABLE
        }
    )
    hes_port = FakeHesCommandPort(mode=HesDispatchMode.SYNC_TERMINAL)
    activities = build_disconnect_activities(
        policy_repo=policy_repo,
        command_repo=cmd_repo,
        raw_event_repo=raw_repo,
        meter_asset_repo=asset_repo,
        meter_hes_binding_repo=InMemoryHesBindingRepo(
            [
                make_binding("M-LIFE"),
                make_binding("M-CRIT"),
                make_binding("M-MOR"),
                make_binding("M-OUT"),
                make_binding("M-NORELAY"),
                make_binding("M-DISC"),
                make_binding("M-PAID"),
                make_binding("M-CISFAIL"),
            ]
        ),
        consumer_repo=consumer_repo,
        meter_event_repo=meter_event_repo,
        hes_command_port=hes_port,
        cis_billing_port=cis_port,
    )
    catalog = WorkflowCatalog.from_workflows((RemoteDisconnectBatchWorkflow,))

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        run_disconnect_workers(env.client, catalog, activities),
    ):
        outcome = await env.client.execute_workflow(
            RemoteDisconnectBatchWorkflow.run,
            RemoteDisconnectBatchInput(
                raw_event_id="ig_raw_elig_1",
                correlation_id="cor-elig-1",
            ),
            id="disconnect-elig-wf-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )

    assert len(hes_port.dispatched) == 0
    assert outcome.blocked_count == 4
    assert outcome.skipped_count == 2
    assert outcome.failed_count == 3
    reasons = {c.meter_serial: c.outcome_reason_code for c in cmd_repo.commands.values()}
    assert reasons["M-LIFE"] is DisconnectReasonCode.BLOCKED_LIFE_SUPPORT
    assert reasons["M-CRIT"] is DisconnectReasonCode.BLOCKED_CRITICAL_CONSUMER
    assert reasons["M-MOR"] is DisconnectReasonCode.BLOCKED_FEEDER_MORATORIUM
    assert reasons["M-OUT"] is DisconnectReasonCode.BLOCKED_ACTIVE_OUTAGE
    assert reasons["M-NORELAY"] is DisconnectReasonCode.REJECTED_NO_DISCONNECT_RELAY
    assert reasons["M-NOBIND"] is DisconnectReasonCode.FAILED_NO_HES_BINDING
    assert reasons["M-DISC"] is DisconnectReasonCode.SKIPPED_ALREADY_DISCONNECTED
    assert reasons["M-PAID"] is DisconnectReasonCode.SKIPPED_PAYMENT_RECEIVED
    assert reasons["M-CISFAIL"] is DisconnectReasonCode.FAILED_CIS_UNAVAILABLE
