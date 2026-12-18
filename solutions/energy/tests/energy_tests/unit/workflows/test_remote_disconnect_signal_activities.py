"""Unit tests for RemoteDisconnectActivities signal processing."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from energy.entities.models import (
    CommandResponseMode,
    CommandTransport,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
)
from energy.workflows.contracts import (
    HesCommandResultSignal,
    PaymentClearedSignal,
    ProcessSignalsBatchRequestDto,
)

from ._remote_disconnect_harness import (
    FakeMdmCallbackPort,
    build_disconnect_activities,
)
from ._remote_disconnect_repos import InMemoryDeviceCommandRepo


@pytest.mark.unit
async def test_late_hes_callback_recorded_without_mutating_terminal_command() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-LATE-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=1),
        total_count=1,
        now_utc=now,
    ).unwrap()
    (await cmd_repo.save_batch(batch)).unwrap()
    expired_cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-LATE-1",
            meter_serial="M-LATE-1",
            expires_at_utc=now + timedelta(hours=1),
        )
        .unwrap()
        .mark_terminal(
            status=DeviceCommandStatus.EXPIRED,
            reason_code=DisconnectReasonCode.EXPIRED_AWAITING_HES,
            detail="Expired",
            completed_at_utc=now + timedelta(hours=1),
        )
        .unwrap()
    )
    (await cmd_repo.save_commands((expired_cmd,))).unwrap()
    activities = build_disconnect_activities(command_repo=cmd_repo)
    res = await activities.process_disconnect_signals_batch(
        ProcessSignalsBatchRequestDto(
            batch_id=batch.id,
            correlation_id="cor-late-1",
            hes_signals=(
                HesCommandResultSignal(
                    command_id=expired_cmd.id,
                    status="SUCCEEDED",
                    detail="Late HES confirmation",
                ),
            ),
            now_utc=now + timedelta(hours=2),
        )
    )
    assert res.processed_hes_signals == 1
    persisted = await cmd_repo.get_command_by_id(expired_cmd.id)
    assert persisted is not None
    assert persisted.status is DeviceCommandStatus.EXPIRED
    assert persisted.late_callback_json is not None
    assert persisted.late_callback_json["status"] == "SUCCEEDED"


@pytest.mark.unit
async def test_streaming_retry_completes_mdm_callback_without_late_corruption() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-STRM-RETRY-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.STREAMING,
        callback_transport=CommandTransport.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        now_utc=now,
    ).unwrap()
    (await cmd_repo.save_batch(batch)).unwrap()
    c1 = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-SR-1",
            meter_serial="M-SR-1",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_terminal(
            status=DeviceCommandStatus.SUCCEEDED,
            reason_code=DisconnectReasonCode.HES_DISCONNECTED,
            detail="Disconnected before transient MDM 503",
            completed_at_utc=now,
        )
        .unwrap()
    )
    (await cmd_repo.save_commands((c1,))).unwrap()
    mdm_cb = FakeMdmCallbackPort()
    activities = build_disconnect_activities(
        command_repo=cmd_repo,
        mdm_callback_port=mdm_cb,
    )
    sig_res = await activities.process_disconnect_signals_batch(
        ProcessSignalsBatchRequestDto(
            batch_id=batch.id,
            correlation_id="cor-sr-1",
            hes_signals=(HesCommandResultSignal(command_id=c1.id, status="SUCCEEDED"),),
            now_utc=now + timedelta(seconds=5),
        )
    )
    assert sig_res.processed_hes_signals == 1
    refreshed_c1 = await cmd_repo.get_command_by_id(c1.id)
    assert refreshed_c1 is not None
    assert refreshed_c1.mdm_callback_delivery_id is not None
    assert refreshed_c1.late_callback_json is None
    assert [ek for ek, _, _ in mdm_cb.deliveries] == ["COMMAND_RESULT"]


@pytest.mark.unit
async def test_process_signals_resolves_payment_by_meter_serial_via_batch_index() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-PAY-SERIAL",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=2,
        now_utc=now,
    ).unwrap()
    (await cmd_repo.save_batch(batch)).unwrap()
    c1 = DeviceCommand.create(
        batch_id=batch.id,
        external_command_id="EXT-PS-1",
        meter_serial="M-PS-1",
        expires_at_utc=now + timedelta(hours=2),
    ).unwrap()
    c2 = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-PS-2",
            meter_serial="M-PS-2",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id=None,
            hes_transport=CommandTransport.REST,
            hes_device_id="DEV-PS-2",
            hes_command_id="hes-ps-2",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now,
        )
        .unwrap()
    )
    (await cmd_repo.save_commands((c1, c2))).unwrap()
    activities = build_disconnect_activities(command_repo=cmd_repo)
    res = await activities.process_disconnect_signals_batch(
        ProcessSignalsBatchRequestDto(
            batch_id=batch.id,
            correlation_id="cor-ps-1",
            payment_signals=(
                PaymentClearedSignal(meter_serial="M-PS-1", payment_reference="PAY-SER-1"),
            ),
            hes_signals=(HesCommandResultSignal(hes_command_id="hes-ps-2", status="SUCCEEDED"),),
            now_utc=now + timedelta(seconds=10),
        )
    )
    assert res.processed_payment_signals == 1
    assert res.processed_hes_signals == 1
    assert res.remaining_async_count == 0
    saved_c1 = await cmd_repo.get_command_by_id(c1.id)
    saved_c2 = await cmd_repo.get_command_by_id(c2.id)
    assert saved_c1 is not None and saved_c1.status is DeviceCommandStatus.SKIPPED
    assert saved_c2 is not None and saved_c2.status is DeviceCommandStatus.SUCCEEDED
