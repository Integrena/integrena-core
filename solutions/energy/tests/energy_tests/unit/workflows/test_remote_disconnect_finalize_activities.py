"""Unit tests for RemoteDisconnectActivities batch finalization."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from energy.entities.models import (
    CommandResponseMode,
    CommandTransport,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandBatchStatus,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
)
from energy.workflows.contracts import (
    FinalizationReason,
    FinalizeDisconnectBatchRequestDto,
)

from ._remote_disconnect_harness import (
    FakeMdmCallbackPort,
    build_disconnect_activities,
)
from ._remote_disconnect_repos import InMemoryDeviceCommandRepo


@pytest.mark.unit
async def test_finalize_streaming_sweeps_missing_command_callbacks() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-STRM-SWEEP",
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
    c2 = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-SR-2",
            meter_serial="M-SR-2",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_terminal(
            status=DeviceCommandStatus.SKIPPED,
            reason_code=DisconnectReasonCode.SKIPPED_PAYMENT_RECEIVED,
            detail="Paid before transient MDM 503",
            completed_at_utc=now,
        )
        .unwrap()
    )
    (await cmd_repo.save_commands((c2,))).unwrap()
    mdm_cb = FakeMdmCallbackPort()
    activities = build_disconnect_activities(
        command_repo=cmd_repo,
        mdm_callback_port=mdm_cb,
    )
    fin_res = await activities.finalize_disconnect_batch(
        FinalizeDisconnectBatchRequestDto(
            batch_id=batch.id,
            policy_key=batch.policy_key,
            correlation_id="cor-sr-2",
            now_utc=now + timedelta(seconds=10),
            finalization_reason=FinalizationReason.COMPLETED,
        )
    )
    assert fin_res.callback_delivered is True
    assert [ek for ek, _, _ in mdm_cb.deliveries] == ["COMMAND_RESULT", "BATCH_COMPLETED"]
    refreshed_c2 = await cmd_repo.get_command_by_id(c2.id)
    assert refreshed_c2 is not None
    assert refreshed_c2.mdm_callback_delivery_id is not None


@pytest.mark.unit
async def test_finalize_flushes_over_200_commands_in_chunks() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-BIG-FIN",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=1),
        total_count=205,
        now_utc=now,
    ).unwrap()
    (await cmd_repo.save_batch(batch)).unwrap()
    cmds = tuple(
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id=f"EXT-BF-{i}",
            meter_serial=f"M-BF-{i}",
            expires_at_utc=now + timedelta(hours=1),
        ).unwrap()
        for i in range(205)
    )
    (await cmd_repo.save_commands(cmds)).unwrap()
    activities = build_disconnect_activities(command_repo=cmd_repo)
    fin = await activities.finalize_disconnect_batch(
        FinalizeDisconnectBatchRequestDto(
            batch_id=batch.id,
            policy_key=batch.policy_key,
            correlation_id="cor-bf-1",
            now_utc=now + timedelta(hours=2),
            finalization_reason=FinalizationReason.CANCELLED,
            cancel_reason="Operator storm cancellation",
        )
    )
    assert fin.cancelled_count == 205
    assert fin.status == DeviceCommandBatchStatus.CANCELLED.value
