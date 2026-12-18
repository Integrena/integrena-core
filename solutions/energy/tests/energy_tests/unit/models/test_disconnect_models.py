"""Pure unit tests (zero mocks) for Energy DisconnectPolicy, Calendar, and DeviceCommand models."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pytest

from energy.entities.models import (
    CalendarEventKind,
    CommandResponseMode,
    CommandTransport,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandBatchStatus,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectPolicy,
    DisconnectReasonCode,
    HappyHourBlackout,
    UtilityCalendarEvent,
)


@pytest.mark.unit
def test_happy_hour_blackout_validation_invariants() -> None:
    assert HappyHourBlackout.create(start_local="25:00", end_local="18:00", label="Bad").is_err
    assert HappyHourBlackout.create(start_local="18:00", end_local="18:00", label="Equal").is_err
    assert HappyHourBlackout.create(start_local="13:00", end_local="14:00", label="   ").is_err


@pytest.mark.unit
def test_disconnect_policy_validation_invariants() -> None:
    assert DisconnectPolicy.create(policy_key="   ", iana_timezone="UTC").is_err
    assert DisconnectPolicy.create(policy_key="p1", iana_timezone="Mars/Olympus").is_err
    assert DisconnectPolicy.create(
        policy_key="p1",
        iana_timezone="UTC",
        allowed_window_start_local="bad",
        allowed_window_end_local="17:00",
    ).is_err
    assert DisconnectPolicy.create(
        policy_key="p1",
        iana_timezone="UTC",
        allowed_window_start_local="17:00",
        allowed_window_end_local="09:00",
    ).is_err
    assert DisconnectPolicy.create(policy_key="p1", iana_timezone="UTC", allowed_weekdays=()).is_err
    assert DisconnectPolicy.create(
        policy_key="p1", iana_timezone="UTC", allowed_weekdays=(9,)
    ).is_err
    assert DisconnectPolicy.create(
        policy_key="p1", iana_timezone="UTC", default_command_ttl_minutes=0
    ).is_err
    assert DisconnectPolicy.create(
        policy_key="p1", iana_timezone="UTC", max_commands_per_hes_per_min=0
    ).is_err
    assert DisconnectPolicy.create(
        policy_key="p1", iana_timezone="UTC", friday_cutoff_local="25:99"
    ).is_err


@pytest.mark.unit
def test_utility_calendar_event_rejects_blank_name() -> None:
    assert UtilityCalendarEvent.create(
        event_date=date(2026, 10, 2),
        kind=CalendarEventKind.PUBLIC_HOLIDAY,
        name="   ",
    ).is_err


@pytest.mark.unit
def test_device_command_batch_state_machine_invariants() -> None:
    now = datetime(2026, 12, 15, 10, 0, 0, tzinfo=UTC)

    assert DeviceCommandBatch.create(
        external_batch_id=" ",
        source_system="mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=1),
        total_count=1,
        temporal_workflow_id="wf-1",
        now_utc=now,
    ).is_err
    assert DeviceCommandBatch.create(
        external_batch_id="B-1",
        source_system="mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now - timedelta(minutes=1),
        total_count=1,
        temporal_workflow_id="wf-1",
        now_utc=now,
    ).is_err
    assert DeviceCommandBatch.create(
        external_batch_id="B-1",
        source_system="mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=1),
        total_count=0,
        temporal_workflow_id="wf-1",
        now_utc=now,
    ).is_err

    batch = DeviceCommandBatch.create(
        external_batch_id="B-OK",
        source_system="mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=2,
        temporal_workflow_id="wf-ok",
        now_utc=now,
    ).unwrap()
    assert (
        batch.transition(status=DeviceCommandBatchStatus.PROCESSING, succeeded_count=5)
        .unwrap_err()
        .code
        == "INVALID_BATCH_COUNTS"
    )
    assert (
        batch.transition(status=DeviceCommandBatchStatus.COMPLETED, completed_at_utc=None)
        .unwrap_err()
        .code
        == "MISSING_COMPLETED_TIMESTAMP"
    )
    assert (
        batch.transition(
            status=DeviceCommandBatchStatus.COMPLETED,
            completed_at_utc=now - timedelta(seconds=1),
        )
        .unwrap_err()
        .code
        == "INVALID_TIMESTAMP_ORDER"
    )

    done_batch = batch.transition(
        status=DeviceCommandBatchStatus.COMPLETED,
        succeeded_count=2,
        completed_at_utc=now + timedelta(minutes=5),
    ).unwrap()
    assert done_batch.is_terminal is True
    assert (
        done_batch.transition(
            status=DeviceCommandBatchStatus.EXPIRED,
            completed_at_utc=now + timedelta(minutes=6),
        )
        .unwrap_err()
        .code
        == "COMMAND_BATCH_ALREADY_TERMINAL"
    )


@pytest.mark.unit
def test_device_command_state_machine_invariants() -> None:
    now = datetime(2026, 12, 15, 10, 0, 0, tzinfo=UTC)
    naive = datetime(2026, 12, 15, 10, 0, 0)
    batch = DeviceCommandBatch.create(
        external_batch_id="B-CMD",
        source_system="mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=2,
        temporal_workflow_id="wf-cmd",
        now_utc=now,
    ).unwrap()

    assert DeviceCommand.create(
        batch_id="",
        external_command_id="E1",
        meter_serial="M1",
        expires_at_utc=now + timedelta(hours=1),
    ).is_err
    assert DeviceCommand.create(
        batch_id=batch.id,
        external_command_id="E1",
        meter_serial="M1",
        expires_at_utc=naive,
    ).is_err

    cmd = DeviceCommand.create(
        batch_id=batch.id,
        external_command_id="E1",
        meter_serial="M1",
        expires_at_utc=now + timedelta(hours=1),
    ).unwrap()
    waiting = cmd.mark_waiting_window(
        reason_code=DisconnectReasonCode.HAPPY_HOUR_BLACKOUT,
        detail="Deferred until 14:00",
        rule_evaluation_json={"rule": "happy_hour"},
    ).unwrap()
    assert waiting.status is DeviceCommandStatus.WAITING_WINDOW

    assert (
        waiting.mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id=None,
            hes_transport=CommandTransport.REST,
            hes_device_id="D1",
            hes_command_id="H1",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=naive,
        )
        .unwrap_err()
        .code
        == "NAIVE_TIMESTAMP"
    )
    assert (
        waiting.mark_dispatched_async(
            hes_vendor="",
            hes_connection_id=None,
            hes_transport=CommandTransport.REST,
            hes_device_id="D1",
            hes_command_id="H1",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now,
        )
        .unwrap_err()
        .code
        == "INVALID_HES_DISPATCH_METADATA"
    )

    dispatched = waiting.mark_dispatched_async(
        hes_vendor="landis_gyr",
        hes_connection_id="ig_con_1",
        hes_transport=CommandTransport.REST,
        hes_device_id="D1",
        hes_command_id="H1",
        hes_delivery_ledger_id=None,
        dispatched_at_utc=now + timedelta(seconds=10),
    ).unwrap()
    assert (
        dispatched.mark_waiting_window(
            reason_code=DisconnectReasonCode.OUTSIDE_ALLOWED_WINDOW,
            detail="nope",
        )
        .unwrap_err()
        .code
        == "INVALID_COMMAND_TRANSITION"
    )
    assert (
        dispatched.mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id="ig_con_1",
            hes_transport=CommandTransport.REST,
            hes_device_id="D1",
            hes_command_id="H2",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now + timedelta(seconds=11),
        )
        .unwrap_err()
        .code
        == "COMMAND_ALREADY_DISPATCHED"
    )
    assert (
        dispatched.mark_terminal(
            status=DeviceCommandStatus.PENDING,
            reason_code=DisconnectReasonCode.HES_DISCONNECTED,
            detail="bad",
            completed_at_utc=now + timedelta(seconds=20),
        )
        .unwrap_err()
        .code
        == "NON_TERMINAL_STATUS"
    )
    assert (
        dispatched.mark_terminal(
            status=DeviceCommandStatus.SUCCEEDED,
            reason_code=DisconnectReasonCode.HES_DISCONNECTED,
            detail="early",
            completed_at_utc=now + timedelta(seconds=5),
        )
        .unwrap_err()
        .code
        == "INVALID_TIMESTAMP_ORDER"
    )

    done = dispatched.mark_terminal(
        status=DeviceCommandStatus.SUCCEEDED,
        reason_code=DisconnectReasonCode.HES_DISCONNECTED,
        detail="ok",
        completed_at_utc=now + timedelta(seconds=20),
    ).unwrap()
    assert (
        done.mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id="ig_con_1",
            hes_transport=CommandTransport.REST,
            hes_device_id="D1",
            hes_command_id="H3",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now + timedelta(seconds=25),
        )
        .unwrap_err()
        .code
        == "COMMAND_ALREADY_TERMINAL"
    )
    assert (
        done.mark_terminal(
            status=DeviceCommandStatus.FAILED,
            reason_code=DisconnectReasonCode.FAILED_NO_HES_BINDING,
            detail="overwrite",
            completed_at_utc=now + timedelta(seconds=30),
        )
        .unwrap_err()
        .code
        == "COMMAND_ALREADY_TERMINAL"
    )

    late = done.record_late_callback({"status": "LATE"})
    assert late.late_callback_json is not None
    assert late.status is DeviceCommandStatus.SUCCEEDED
