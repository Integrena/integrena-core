"""Narrow PG16 SAVEPOINT integration tests for OpsReadRepository device command queries."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryTransport,
    SqlAlchemyDeliveryLedgerRepository,
)
from energy.entities.models import (
    CommandResponseMode,
    CommandTransport,
    DeliverySourceRefType,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    HesDispatchMode,
)
from energy.entities.repositories import (
    SqlAlchemyDeviceCommandRepository,
    SqlAlchemyOpsReadRepository,
)


@pytest.mark.narrow_integration
async def test_ops_read_repository_queries_device_commands_batches_deliveries_pg(
    db_session: AsyncSession,
) -> None:
    now = datetime(2026, 6, 1, 14, 0, tzinfo=UTC)
    cmd_repo = SqlAlchemyDeviceCommandRepository(db_session)
    dlv_repo = SqlAlchemyDeliveryLedgerRepository(db_session)
    read_repo = SqlAlchemyOpsReadRepository(db_session)

    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-OPS-PG-01",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=3),
        total_count=1,
        temporal_workflow_id="wf-ops-read-pg-01",
        now_utc=now,
    ).unwrap()
    assert (await cmd_repo.save_batch(batch)).is_ok

    dlv = DeliveryLedgerEntry.in_flight(
        idempotency_key="hes_cmd:landis_gyr:ops_pg_01",
        target_system="landis_gyr",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.DEVICE_COMMAND_BATCH,
        source_ref_id=batch.id,
        record_count=1,
        payload_sha256=hashlib.sha256(b"cmd-pg").hexdigest(),
        request_payload_json={"meter_serial": "MTR-OPS-PG-01"},
        correlation_id="corr-ops-cmd-pg",
        created_at_utc=now,
    ).unwrap()
    assert (await dlv_repo.claim_in_flight(dlv, now_utc=now)).is_ok

    cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-OPS-PG-01",
            meter_serial="MTR-OPS-PG-01",
            service_point_code="SP-OPS-PG-01",
            account_number="ACC-OPS-PG-01",
            expires_at_utc=now + timedelta(hours=3),
        )
        .unwrap()
        .mark_terminal(
            status=DeviceCommandStatus.SUCCEEDED,
            reason_code=DisconnectReasonCode.HES_DISCONNECTED,
            detail="Relay opened",
            completed_at_utc=now + timedelta(seconds=10),
            dispatched_at_utc=now + timedelta(seconds=2),
            hes_vendor="landis_gyr",
            hes_transport=CommandTransport.REST,
            hes_dispatch_mode=HesDispatchMode.SYNC_TERMINAL,
            hes_delivery_ledger_id=dlv.id,
        )
        .unwrap()
    )
    assert (await cmd_repo.save_commands([cmd])).is_ok

    counts = await read_repo.get_entity_catalog_counts()
    assert counts["device_commands"] >= 1

    listed = await read_repo.list_device_commands(
        query="MTR-OPS-PG-01",
        status="SUCCEEDED",
        batch_id=batch.id,
    )
    assert len(listed) == 1
    assert listed[0].id == cmd.id
    assert (
        await read_repo.count_device_commands(
            query="MTR-OPS-PG-01",
            status="SUCCEEDED",
            batch_id=batch.id,
        )
        == 1
    )

    by_id = await read_repo.get_device_command_by_id_or_external(cmd.id)
    assert by_id is not None
    by_ext = await read_repo.get_device_command_by_id_or_external("EXT-OPS-PG-01")
    assert by_ext is not None and by_ext.id == cmd.id

    batches = await read_repo.list_device_command_batches(status="RECEIVED")
    assert any(b.id == batch.id for b in batches)
    assert await read_repo.count_device_command_batches(status="RECEIVED") >= 1
    fetched_batch = await read_repo.get_device_command_batch_by_id(batch.id)
    assert fetched_batch is not None
    by_wf = await read_repo.get_device_command_batch_by_workflow_id("wf-ops-read-pg-01")
    assert by_wf is not None and by_wf.id == batch.id
