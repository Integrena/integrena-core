"""Unit tests for DeviceCommandStreamCorrelationResolver."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import cast

import pytest

from energy.entities.models import (
    CommandResponseMode,
    CommandTransport,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandType,
)
from energy.entities.repositories import DatabaseProviderDeviceCommandRepository
from energy.workflows.correlation import DeviceCommandStreamCorrelationResolver
from seedwork import DomainError, Result
from temporal import StreamSignalTarget


@pytest.mark.asyncio
@pytest.mark.unit
async def test_device_command_correlation_resolver_resolves_signal_targets() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-COR-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.KAFKA,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.KAFKA,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="wf-corr-1",
        now_utc=now,
    ).unwrap()
    cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-1",
            meter_serial="M-1",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id=None,
            hes_transport=CommandTransport.KAFKA,
            hes_device_id="DEV-1",
            hes_command_id="hes-cmd-99",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now,
        )
        .unwrap()
    )

    class _StubCommandRepo:
        def __init__(self) -> None:
            self.cmd = cmd
            self.saved: list[DeviceCommand] = []

        async def get_command_by_id(self, command_id: str) -> DeviceCommand | None:
            return self.cmd if command_id == self.cmd.id else None

        async def get_command_by_hes_command_id(
            self, *, hes_vendor: str, hes_command_id: str
        ) -> DeviceCommand | None:
            if hes_vendor == "landis_gyr" and hes_command_id == "hes-cmd-99":
                return self.cmd
            return None

        async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None:
            return batch if batch_id == batch.id else None

        async def save_commands(
            self, commands: Sequence[DeviceCommand]
        ) -> Result[tuple[DeviceCommand, ...], DomainError]:
            self.saved.extend(commands)
            return Result.ok(tuple(commands))

    repo = _StubCommandRepo()
    resolver = DeviceCommandStreamCorrelationResolver(
        cast("DatabaseProviderDeviceCommandRepository", repo)
    )
    by_id = (await resolver.resolve_signal_target(correlation_key=cmd.id, payload={})).unwrap()
    assert by_id == StreamSignalTarget(workflow_id="wf-corr-1", record_id=cmd.id, is_terminal=False)

    by_hes = (
        await resolver.resolve_signal_target(
            correlation_key="hes-cmd-99",
            payload={"hes_vendor": "landis_gyr", "hes_command_id": "hes-cmd-99"},
        )
    ).unwrap()
    assert by_hes == StreamSignalTarget(
        workflow_id="wf-corr-1", record_id=cmd.id, is_terminal=False
    )

    missing = (await resolver.resolve_signal_target(correlation_key="nope", payload={})).unwrap()
    assert missing is None

    late_res = await resolver.record_late_signal(record_id=cmd.id, payload={"status": "SUCCEEDED"})
    assert late_res.is_ok
    assert len(repo.saved) == 1
    assert repo.saved[0].late_callback_json == {"status": "SUCCEEDED"}

    missing_late = await resolver.record_late_signal(record_id="ig_cmd_missing", payload={})
    assert missing_late.is_ok


@pytest.mark.asyncio
@pytest.mark.unit
async def test_device_command_correlation_resolver_maps_db_outages_to_transient_error() -> None:
    class _FailingRepo:
        async def get_command_by_id(self, command_id: str) -> DeviceCommand | None:
            _ = command_id
            raise ConnectionError("pg down")

        async def get_command_by_hes_command_id(
            self, *, hes_vendor: str, hes_command_id: str
        ) -> DeviceCommand | None:
            _ = (hes_vendor, hes_command_id)
            raise ConnectionError("pg down")

        async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None:
            _ = batch_id
            raise ConnectionError("pg down")

        async def save_commands(
            self, commands: Sequence[DeviceCommand]
        ) -> Result[tuple[DeviceCommand, ...], DomainError]:
            _ = commands
            raise ConnectionError("pg down")

    resolver = DeviceCommandStreamCorrelationResolver(
        cast("DatabaseProviderDeviceCommandRepository", _FailingRepo())
    )
    resolve_res = await resolver.resolve_signal_target(correlation_key="ig_cmd_1", payload={})
    assert resolve_res.is_err
    assert resolve_res.unwrap_err().code == "STREAM_CORRELATION_DB_UNAVAILABLE"

    late_res = await resolver.record_late_signal(record_id="ig_cmd_1", payload={"status": "FAILED"})
    assert late_res.is_err
    assert late_res.unwrap_err().code == "STREAM_LATE_SIGNAL_DB_UNAVAILABLE"
