"""Unit tests for RemoteDisconnectActivities initialization and HES dispatch chunking."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from temporalio.exceptions import ApplicationError

from energy.entities.models import (
    CommandResponseMode,
    CommandTransport,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandStatus,
    DeviceCommandType,
)
from energy.workflows.contracts import (
    DispatchHesChunkRequestDto,
    InitializeBatchRequestDto,
)
from energy.workflows.gateways.ports import HesCommandDispatchResult
from seedwork import ConflictError, DomainError, Result

from ._fakes import InMemoryMeterAssetRepo
from ._remote_disconnect_harness import (
    FakeHesCommandPort,
    build_disconnect_activities,
    make_asset,
    make_binding,
)
from ._remote_disconnect_repos import (
    InMemoryDeviceCommandRepo,
    InMemoryHesBindingRepo,
    InMemoryRawEventRepo,
)


class _ConflictHesPort(FakeHesCommandPort):
    def __init__(self, *, code: str, message: str, remediation_hint: str) -> None:
        super().__init__()
        self._code = code
        self._message = message
        self._remediation_hint = remediation_hint

    async def dispatch_device_command(
        self,
        *,
        batch_id: str,
        command: DeviceCommand,
        hes_vendor: str,
        hes_device_id: str,
        hes_connection_id: str | None,
        command_type: DeviceCommandType,
        correlation_id: str,
        expires_at_utc: datetime,
    ) -> Result[HesCommandDispatchResult, DomainError]:
        _ = (
            batch_id,
            command,
            hes_vendor,
            hes_device_id,
            hes_connection_id,
            command_type,
            correlation_id,
            expires_at_utc,
        )
        return Result.fail(
            ConflictError(
                code=self._code,
                message=self._message,
                remediation_hint=self._remediation_hint,
            )
        )


@pytest.mark.unit
async def test_initialize_rejects_duplicate_external_batch_owned_by_other_workflow() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    raw_repo = InMemoryRawEventRepo()
    raw_repo.seed_json(
        "ig_raw_dup_1",
        {
            "batch_id": "MDM-DUP-1",
            "source_system": "oracle_mdm",
            "commands": [{"meter_serial": "M-DUP-1"}],
        },
        received_at=now,
    )
    existing = DeviceCommandBatch.create(
        external_batch_id="MDM-DUP-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="wf-owner-1",
        now_utc=now,
    ).unwrap()
    (await cmd_repo.save_batch(existing)).unwrap()
    activities = build_disconnect_activities(
        command_repo=cmd_repo,
        raw_event_repo=raw_repo,
    )
    with pytest.raises(ApplicationError) as exc_info:
        await activities.initialize_disconnect_batch(
            InitializeBatchRequestDto(
                raw_event_id="ig_raw_dup_1",
                correlation_id="cor-dup-2",
                workflow_id="wf-intruder-2",
                now_utc=now,
            )
        )
    assert exc_info.value.type == "DUPLICATE_EXTERNAL_BATCH_ACTIVE"
    assert exc_info.value.non_retryable is True


@pytest.mark.unit
async def test_dispatch_chunk_retries_on_delivery_already_in_flight() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-INFLIGHT-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        now_utc=now,
    ).unwrap()
    (await cmd_repo.save_batch(batch)).unwrap()
    cmd = DeviceCommand.create(
        batch_id=batch.id,
        external_command_id="EXT-IF-1",
        meter_serial="M-IF-1",
        expires_at_utc=now + timedelta(hours=2),
    ).unwrap()
    (await cmd_repo.save_commands((cmd,))).unwrap()

    activities = build_disconnect_activities(
        command_repo=cmd_repo,
        meter_asset_repo=InMemoryMeterAssetRepo([make_asset("M-IF-1")]),
        meter_hes_binding_repo=InMemoryHesBindingRepo([make_binding("M-IF-1")]),
        hes_command_port=_ConflictHesPort(
            code="DELIVERY_ALREADY_IN_FLIGHT",
            message="Delivery lease active.",
            remediation_hint="Retry after lease expires.",
        ),
    )
    with pytest.raises(ApplicationError) as exc_info:
        await activities.dispatch_hes_command_chunk(
            DispatchHesChunkRequestDto(
                batch_id=batch.id,
                hes_vendor="landis_gyr",
                hes_connection_id=None,
                correlation_id="cor-if-1",
                now_utc=now,
                command_ids=(cmd.id,),
            )
        )
    assert exc_info.value.type == "DELIVERY_ALREADY_IN_FLIGHT"
    assert exc_info.value.non_retryable is False
    persisted = await cmd_repo.get_command_by_id(cmd.id)
    assert persisted is not None
    assert persisted.status is DeviceCommandStatus.PENDING


@pytest.mark.unit
async def test_dispatch_chunk_raises_non_retryable_on_stale_in_flight_delivery() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-STALE-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        now_utc=now,
    ).unwrap()
    (await cmd_repo.save_batch(batch)).unwrap()
    cmd = DeviceCommand.create(
        batch_id=batch.id,
        external_command_id="EXT-ST-1",
        meter_serial="M-ST-1",
        expires_at_utc=now + timedelta(hours=2),
    ).unwrap()
    (await cmd_repo.save_commands((cmd,))).unwrap()

    activities = build_disconnect_activities(
        command_repo=cmd_repo,
        meter_asset_repo=InMemoryMeterAssetRepo([make_asset("M-ST-1")]),
        meter_hes_binding_repo=InMemoryHesBindingRepo([make_binding("M-ST-1")]),
        hes_command_port=_ConflictHesPort(
            code="DELIVERY_STALE_IN_FLIGHT_REQUIRES_RECONCILIATION",
            message="Stale in-flight lease requires manual reconciliation.",
            remediation_hint="Reconcile delivery ledger before retrying.",
        ),
    )
    with pytest.raises(ApplicationError) as exc_info:
        await activities.dispatch_hes_command_chunk(
            DispatchHesChunkRequestDto(
                batch_id=batch.id,
                hes_vendor="landis_gyr",
                hes_connection_id=None,
                correlation_id="cor-st-1",
                now_utc=now,
                command_ids=(cmd.id,),
            )
        )
    assert exc_info.value.type == "DELIVERY_STALE_IN_FLIGHT_REQUIRES_RECONCILIATION"
    assert exc_info.value.non_retryable is True
    persisted = await cmd_repo.get_command_by_id(cmd.id)
    assert persisted is not None
    assert persisted.status is DeviceCommandStatus.PENDING
