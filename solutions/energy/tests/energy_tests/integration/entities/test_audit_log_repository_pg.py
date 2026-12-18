"""Narrow PG16 SAVEPOINT integration tests for SqlAlchemyAuditLogRepository."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from audit import (
    OperatorAuditEntry,
    PlatformAuditAction,
    SqlAlchemyAuditLogRepository,
)
from energy.entities.models import EnergyAuditAction


@pytest.mark.narrow_integration
async def test_audit_log_repository_appends_filters_entries_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyAuditLogRepository(db_session)
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    first = OperatorAuditEntry.create(
        actor_subject="usr_alice",
        action=PlatformAuditAction.DELIVERY_REPLAY.value,
        resource_type="delivery_ledger",
        resource_id="ig_dlv_1",
        reason="INC-100",
        metadata={"target_system": "oracle_mdm"},
        created_at_utc=now,
    )
    second = OperatorAuditEntry.create(
        actor_subject="usr_bob",
        action=EnergyAuditAction.QUARANTINE_REPROCESS.value,
        resource_type="batch_manifest",
        resource_id="ig_bat_1",
        reason="INC-101",
        created_at_utc=now + timedelta(minutes=1),
    )
    assert (await repo.append(first)).is_ok
    assert (await repo.append(second)).is_ok

    dup = await repo.append(first)
    assert dup.is_err
    assert dup.unwrap_err().code == "DUPLICATE_AUDIT_LOG_ID"

    filtered = await repo.list_recent(
        actor_subject="usr_alice", action=PlatformAuditAction.DELIVERY_REPLAY.value
    )
    assert len(filtered) == 1
    assert filtered[0].id == first.id
    assert (
        await repo.count_recent(
            actor_subject="usr_alice", action=PlatformAuditAction.DELIVERY_REPLAY.value
        )
        == 1
    )


@pytest.mark.narrow_integration
async def test_audit_log_trigger_blocks_update_delete_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyAuditLogRepository(db_session)
    entry = OperatorAuditEntry.create(
        actor_subject="usr_alice",
        action=PlatformAuditAction.DELIVERY_REPLAY.value,
        resource_type="delivery_ledger",
        resource_id="ig_dlv_immutable",
        reason="INC-IMMUTABLE",
        created_at_utc=datetime(2026, 6, 1, 12, 0, tzinfo=UTC),
    )
    assert (await repo.append(entry)).is_ok

    with pytest.raises(DBAPIError, match="append-only"):
        async with db_session.begin_nested():
            await db_session.execute(
                text("UPDATE audit_log SET reason = 'tampered' WHERE id = :id"),
                {"id": entry.id},
            )

    with pytest.raises(DBAPIError, match="append-only"):
        async with db_session.begin_nested():
            await db_session.execute(
                text("DELETE FROM audit_log WHERE id = :id"),
                {"id": entry.id},
            )
