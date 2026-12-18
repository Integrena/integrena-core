"""Unit tests for EnergyCommandCorrelationResolver."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import pytest

from energy.api.command_correlation import EnergyCommandCorrelationResolver
from energy.entities.models import (
    CommandResponseMode,
    CommandTransport,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandType,
)
from seedwork import DomainError, Result, TransientError


class _InMemoryCommandRepo:
    def __init__(
        self,
        *,
        batches: Sequence[DeviceCommandBatch] = (),
        commands: Sequence[DeviceCommand] = (),
        fail_save: DomainError | None = None,
    ) -> None:
        self.batches = {b.id: b for b in batches}
        self.commands = {c.id: c for c in commands}
        self._fail_save = fail_save

    async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None:
        return self.batches.get(batch_id)

    async def get_batches_by_ids(self, batch_ids: Sequence[str]) -> tuple[DeviceCommandBatch, ...]:
        return tuple(self.batches[bid] for bid in batch_ids if bid in self.batches)

    async def save_commands(
        self, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommand, ...], DomainError]:
        if self._fail_save is not None:
            return Result.fail(self._fail_save)
        for cmd in commands:
            self.commands[cmd.id] = cmd
        return Result.ok(tuple(commands))

    async def get_command_by_id(self, command_id: str) -> DeviceCommand | None:
        return self.commands.get(command_id)

    async def get_command_by_hes_command_id(
        self, *, hes_vendor: str, hes_command_id: str
    ) -> DeviceCommand | None:
        for cmd in self.commands.values():
            if cmd.hes_vendor == hes_vendor and cmd.hes_command_id == hes_command_id:
                return cmd
        return None

    async def list_active_commands_by_account(
        self, account_number: str
    ) -> tuple[DeviceCommand, ...]:
        return tuple(
            c
            for c in self.commands.values()
            if c.account_number == account_number and not c.is_terminal
        )


def _sample_batch_and_command() -> tuple[DeviceCommandBatch, DeviceCommand]:
    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="EXT-001",
        source_system="sap_isu",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="cmd:cis-webhook:abc123",
    ).unwrap()
    cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-CMD-1",
            meter_serial="MTR-100",
            account_number="ACC-900",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id="ig_con_lg",
            hes_transport=CommandTransport.REST,
            hes_device_id="DEV-100",
            hes_command_id="HES-CMD-77",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now,
        )
        .unwrap()
    )
    return batch, cmd


@pytest.mark.unit
async def test_resolver_matches_by_hes_command_id_scoped_to_connection() -> None:
    batch, cmd = _sample_batch_and_command()
    resolver = EnergyCommandCorrelationResolver(
        command_repo=_InMemoryCommandRepo(batches=(batch,), commands=(cmd,))
    )
    target = await resolver.resolve_signal_targets(
        endpoint_slug="hes-callback",
        bound_connection_id="ig_con_lg",
        bound_vendor="landis_gyr",
        signal_name="hes_command_ack",
        correlation_value="HES-CMD-77",
    )
    assert target.workflow_ids == ("cmd:cis-webhook:abc123",)
    assert target.matched_command_id == cmd.id


@pytest.mark.unit
async def test_resolver_isolates_cross_connection_callbacks() -> None:
    batch, cmd = _sample_batch_and_command()
    resolver = EnergyCommandCorrelationResolver(
        command_repo=_InMemoryCommandRepo(batches=(batch,), commands=(cmd,))
    )
    target = await resolver.resolve_signal_targets(
        endpoint_slug="other-hes",
        bound_connection_id="ig_con_other",
        bound_vendor="landis_gyr",
        signal_name="hes_command_ack",
        correlation_value="HES-CMD-77",
    )
    assert target.workflow_ids == ()
    assert target.matched_command_id is None


@pytest.mark.unit
async def test_resolver_matches_account_payment_cleared_signal() -> None:
    batch, cmd = _sample_batch_and_command()
    resolver = EnergyCommandCorrelationResolver(
        command_repo=_InMemoryCommandRepo(batches=(batch,), commands=(cmd,))
    )
    target = await resolver.resolve_signal_targets(
        endpoint_slug="cis-payments",
        bound_connection_id=None,
        bound_vendor=None,
        signal_name="payment_cleared",
        correlation_value="ACC-900",
    )
    assert target.workflow_ids == ("cmd:cis-webhook:abc123",)
    assert target.matched_command_id is None


@pytest.mark.unit
async def test_resolver_records_late_callback_when_workflow_closed() -> None:
    batch, cmd = _sample_batch_and_command()
    repo = _InMemoryCommandRepo(batches=(batch,), commands=(cmd,))
    resolver = EnergyCommandCorrelationResolver(command_repo=repo)
    res = await resolver.record_late_callback(
        matched_command_id=cmd.id,
        raw_event_id="ig_rev_99",
        correlation_id="corr-99",
        received_at_utc=datetime(2026, 12, 17, 13, 0, tzinfo=UTC),
        bronze_uri="s3://bronze/late.json",
        parsed_payload={"status": "CONFIRMED"},
    )
    assert res.is_ok
    assert res.unwrap() is True
    updated = repo.commands[cmd.id]
    assert updated.late_callback_json is not None


@pytest.mark.unit
async def test_resolver_isolates_command_id_lookup_by_vendor_when_unbound() -> None:
    batch, cmd = _sample_batch_and_command()
    resolver = EnergyCommandCorrelationResolver(
        command_repo=_InMemoryCommandRepo(batches=(batch,), commands=(cmd,))
    )
    mismatch = await resolver.resolve_signal_targets(
        endpoint_slug="itron-callback",
        bound_connection_id=None,
        bound_vendor=None,
        signal_name="hes_command_ack",
        correlation_value=cmd.id,
    )
    assert mismatch.workflow_ids == ()
    assert mismatch.matched_command_id is None

    matched = await resolver.resolve_signal_targets(
        endpoint_slug="landis-gyr",
        bound_connection_id=None,
        bound_vendor=None,
        signal_name="hes_command_ack",
        correlation_value=cmd.id,
    )
    assert matched.workflow_ids == ("cmd:cis-webhook:abc123",)
    assert matched.matched_command_id == cmd.id


@pytest.mark.unit
async def test_resolver_records_inline_late_callback_when_bronze_uri_absent() -> None:
    batch, cmd = _sample_batch_and_command()
    repo = _InMemoryCommandRepo(batches=(batch,), commands=(cmd,))
    resolver = EnergyCommandCorrelationResolver(command_repo=repo)
    res = await resolver.record_late_callback(
        matched_command_id=cmd.id,
        raw_event_id="ig_rev_inline",
        correlation_id="corr-inline",
        received_at_utc=datetime(2026, 12, 17, 13, 0, tzinfo=UTC),
        bronze_uri=None,
        parsed_payload={"status": "CONFIRMED"},
    )
    assert res.is_ok and res.unwrap() is True
    late = repo.commands[cmd.id].late_callback_json
    assert late is not None
    assert late["payload"] == {"status": "CONFIRMED"}


@pytest.mark.unit
async def test_resolver_returns_false_when_late_callback_command_missing() -> None:
    resolver = EnergyCommandCorrelationResolver(command_repo=_InMemoryCommandRepo())
    res = await resolver.record_late_callback(
        matched_command_id="ig_dcm_missing",
        raw_event_id="ig_rev_missing",
        correlation_id="corr-missing",
        received_at_utc=datetime(2026, 12, 17, 13, 0, tzinfo=UTC),
        bronze_uri=None,
        parsed_payload=None,
    )
    assert res.is_ok and res.unwrap() is False


@pytest.mark.unit
async def test_resolver_propagates_late_callback_persistence_failure() -> None:
    batch, cmd = _sample_batch_and_command()
    repo = _InMemoryCommandRepo(
        batches=(batch,),
        commands=(cmd,),
        fail_save=TransientError(code="DB_UNAVAILABLE", message="write failed"),
    )
    resolver = EnergyCommandCorrelationResolver(command_repo=repo)
    res = await resolver.record_late_callback(
        matched_command_id=cmd.id,
        raw_event_id="ig_rev_fail",
        correlation_id="corr-fail",
        received_at_utc=datetime(2026, 12, 17, 13, 0, tzinfo=UTC),
        bronze_uri=None,
        parsed_payload={"status": "CONFIRMED"},
    )
    assert res.is_err
    assert res.unwrap_err().code == "DB_UNAVAILABLE"
