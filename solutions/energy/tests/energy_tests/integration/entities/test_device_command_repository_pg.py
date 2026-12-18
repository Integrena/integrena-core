"""PostgreSQL 16 nested-SAVEPOINT narrow integration tests for DeviceCommandRepository."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from energy.entities.models import (
    CommandResponseMode,
    CommandTransport,
    Consumer,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandBatchStatus,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    MeterAsset,
    ServicePoint,
)
from energy.entities.repositories import (
    SqlAlchemyConsumerRepository,
    SqlAlchemyDeviceCommandRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyServicePointRepository,
)

pytestmark = pytest.mark.narrow_integration


@pytest.mark.asyncio
async def test_safety_flag_columns_round_trip_pg(
    db_session: AsyncSession,
) -> None:
    consumer_repo = SqlAlchemyConsumerRepository(db_session)
    meter_repo = SqlAlchemyMeterAssetRepository(db_session)

    now = datetime.now(UTC)
    consumer = Consumer.create(
        account_number="ACC-LIFE-PG-1",
        full_name="Protected Medical Account",
        is_life_support=True,
        is_critical_infrastructure=False,
    ).unwrap()
    saved_c = (await consumer_repo.upsert(consumer)).unwrap()
    assert saved_c.is_life_support is True

    meter = MeterAsset.create(
        meter_serial="MTR-NORELAY-PG-1",
        iana_timezone="Asia/Kolkata",
        effective_from_utc=now - timedelta(days=1),
        has_disconnect_relay=False,
    ).unwrap()
    saved_m = (await meter_repo.upsert_scd2(meter)).unwrap()
    assert saved_m.has_disconnect_relay is False


@pytest.mark.asyncio
async def test_device_command_batch_lifecycle_pg(
    db_session: AsyncSession,
) -> None:
    cmd_repo = SqlAlchemyDeviceCommandRepository(db_session)
    now = datetime.now(UTC)

    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-BATCH-PG-001",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=4),
        total_count=1,
        temporal_workflow_id="disconnect:test_pg_1",
    ).unwrap()
    saved_batch = (await cmd_repo.save_batch(batch)).unwrap()

    cmd = DeviceCommand.create(
        batch_id=saved_batch.id,
        external_command_id="CMD-EXT-01",
        meter_serial="MTR-NORELAY-PG-1",
        account_number="ACC-LIFE-PG-1",
        expires_at_utc=now + timedelta(hours=4),
    ).unwrap()
    dispatched = cmd.mark_dispatched_async(
        hes_vendor="landis_gyr",
        hes_connection_id=None,
        hes_transport=CommandTransport.REST,
        hes_device_id="DEV-01",
        hes_command_id="LG-ASYNC-999",
        hes_delivery_ledger_id=None,
        dispatched_at_utc=now,
    ).unwrap()
    (await cmd_repo.save_commands((dispatched,))).unwrap()

    by_hes = await cmd_repo.get_command_by_hes_command_id(
        hes_vendor="landis_gyr",
        hes_command_id="LG-ASYNC-999",
    )
    assert by_hes is not None and by_hes.id == cmd.id
    active = await cmd_repo.list_active_commands_by_account("ACC-LIFE-PG-1")
    assert len(active) == 1

    completed = dispatched.mark_terminal(
        status=DeviceCommandStatus.SUCCEEDED,
        reason_code=DisconnectReasonCode.HES_DISCONNECTED,
        detail="Relay opened successfully.",
        completed_at_utc=now + timedelta(seconds=5),
    ).unwrap()
    (await cmd_repo.save_commands((completed,))).unwrap()
    assert await cmd_repo.list_active_commands_by_account("ACC-LIFE-PG-1") == ()

    # Verify batch queries, terminal immutability, total_count immutability, and batch_id guard
    assert await cmd_repo.get_batch_by_id(saved_batch.id) is not None
    assert (
        await cmd_repo.get_batch_by_external_id(
            source_system="oracle_mdm", external_batch_id="MDM-BATCH-PG-001"
        )
        is not None
    )
    by_ids = await cmd_repo.get_batches_by_ids((saved_batch.id,))
    assert any(b.id == saved_batch.id for b in by_ids)
    listed_cmds = await cmd_repo.list_commands_by_batch(saved_batch.id)
    assert len(listed_cmds) == 1

    # Terminal command overwrite blocked
    reopened = replace(completed, status=DeviceCommandStatus.FAILED)
    err_term = await cmd_repo.save_commands((reopened,))
    assert err_term.is_err and err_term.unwrap_err().code == "COMMAND_ALREADY_TERMINAL"

    # Cross-batch command overwrite blocked
    wrong_batch = replace(completed, batch_id="ig_dcb_other_batch")
    err_batch = await cmd_repo.save_commands((wrong_batch,))
    assert err_batch.is_err and err_batch.unwrap_err().code == "COMMAND_BATCH_MISMATCH"

    # Immutable total_count blocked
    mutated_total = replace(saved_batch, total_count=99)
    err_total = await cmd_repo.save_batch(mutated_total)
    assert err_total.is_err and err_total.unwrap_err().code == "COMMAND_BATCH_TOTAL_IMMUTABLE"

    # Terminal batch immutability enforced
    terminal_batch = saved_batch.transition(
        status=DeviceCommandBatchStatus.COMPLETED,
        succeeded_count=1,
        completed_at_utc=now + timedelta(seconds=10),
    ).unwrap()
    (await cmd_repo.save_batch(terminal_batch)).unwrap()
    err_term_batch = await cmd_repo.save_batch(
        replace(terminal_batch, status=DeviceCommandBatchStatus.EXPIRED)
    )
    assert (
        err_term_batch.is_err
        and err_term_batch.unwrap_err().code == "COMMAND_BATCH_ALREADY_TERMINAL"
    )


@pytest.mark.asyncio
async def test_device_command_bulk_queries_pg(db_session: AsyncSession) -> None:
    cmd_repo = SqlAlchemyDeviceCommandRepository(db_session)
    consumer_repo = SqlAlchemyConsumerRepository(db_session)
    sp_repo = SqlAlchemyServicePointRepository(db_session)

    now = datetime.now(UTC)
    c1 = Consumer.create(account_number="ACC-BULK-1", full_name="Alice").unwrap()
    c2 = Consumer.create(account_number="ACC-BULK-2", full_name="Bob").unwrap()
    (await consumer_repo.upsert(c1)).unwrap()
    (await consumer_repo.upsert(c2)).unwrap()
    found_consumers = await consumer_repo.get_by_account_numbers(
        ("ACC-BULK-1", "ACC-BULK-2", "ACC-NONE")
    )
    assert set(found_consumers.keys()) == {"ACC-BULK-1", "ACC-BULK-2"}
    assert await consumer_repo.get_by_account_numbers(()) == {}

    sp1 = ServicePoint.create(
        service_point_code="SP-BULK-1",
        premise_code="PRM-BULK-1",
    ).unwrap()
    (await sp_repo.upsert(sp1)).unwrap()
    found_sps = await sp_repo.get_by_codes(("SP-BULK-1", "SP-NONE"))
    assert set(found_sps.keys()) == {"SP-BULK-1"}
    assert await sp_repo.get_by_codes(()) == {}

    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-BULK-PG-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.KAFKA,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.KAFKA,
        expires_at_utc=now + timedelta(hours=3),
        total_count=3,
        policy_key="commercial_disconnect",
        temporal_workflow_id="cmd-remote_disconnect_commands-MDM-BULK-PG-1",
        now_utc=now,
    ).unwrap()
    cmd1 = replace(
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-B-1",
            meter_serial="MTR-B-1",
            account_number="ACC-BULK-1",
            expires_at_utc=now + timedelta(hours=3),
        ).unwrap(),
        hes_vendor="landis_gyr",
    )
    cmd2 = replace(
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-B-2",
            meter_serial="MTR-B-2",
            account_number="ACC-BULK-2",
            expires_at_utc=now + timedelta(hours=3),
        ).unwrap(),
        hes_vendor="landis_gyr",
    )
    cmd3 = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-B-3",
            meter_serial="MTR-B-3",
            account_number="ACC-BULK-3",
            expires_at_utc=now + timedelta(hours=3),
        )
        .unwrap()
        .mark_terminal(
            status=DeviceCommandStatus.CANCELLED,
            reason_code=DisconnectReasonCode.CANCELLED_BY_OPERATOR,
            detail="Cancelled by operator",
            completed_at_utc=now,
        )
        .unwrap()
    )

    saved_batch, saved_cmds = (
        await cmd_repo.create_batch_with_commands(batch, (cmd1, cmd2, cmd3))
    ).unwrap()
    assert saved_batch.policy_key == "commercial_disconnect"
    assert len(saved_cmds) == 3

    by_wf = await cmd_repo.get_batch_by_workflow_id("cmd-remote_disconnect_commands-MDM-BULK-PG-1")
    assert by_wf is not None and by_wf.id == batch.id

    fetched_ids = await cmd_repo.get_commands_by_ids((cmd1.id, cmd3.id))
    assert {c.id for c in fetched_ids} == {cmd1.id, cmd3.id}
    assert await cmd_repo.get_commands_by_ids(()) == ()

    by_status = await cmd_repo.list_commands_by_batch_and_status(
        batch.id, (DeviceCommandStatus.CANCELLED,)
    )
    assert [c.id for c in by_status] == [cmd3.id]
    assert await cmd_repo.list_commands_by_batch_and_status(batch.id, ()) == ()

    pending_hes = await cmd_repo.list_pending_commands_for_hes(
        batch.id, hes_vendor="landis_gyr", hes_connection_id=None, limit=10
    )
    assert {c.id for c in pending_hes} == {cmd1.id, cmd2.id}

    by_accts = await cmd_repo.list_commands_by_batch_and_accounts(
        batch.id, ("ACC-BULK-1", "ACC-BULK-3")
    )
    assert [c.id for c in by_accts] == [cmd1.id]
    assert await cmd_repo.list_commands_by_batch_and_accounts(batch.id, ()) == ()

    counts = await cmd_repo.count_commands_by_status(batch.id)
    assert counts[DeviceCommandStatus.PENDING] == 2
    assert counts[DeviceCommandStatus.CANCELLED] == 1

    cancelled_batch = saved_batch.transition(
        status=DeviceCommandBatchStatus.CANCELLED,
        cancelled_count=3,
        completed_at_utc=now + timedelta(seconds=10),
    ).unwrap()
    persisted_cancelled = (await cmd_repo.save_batch(cancelled_batch)).unwrap()
    assert persisted_cancelled.cancelled_count == 3
