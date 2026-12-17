"""Narrow PostgreSQL integration tests for platform/audit CQRS queries and DatabaseProvider wrappers."""

from __future__ import annotations

import hashlib
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from audit import (
    DatabaseProviderAuditLogRepository,
    DatabaseProviderRawEventRepository,
    OperatorAuditEntry,
    PlatformAuditAction,
    RawEventAudit,
    SqlAlchemyRawEventAuditRepository,
)
from database import DatabaseProvider


@pytest.mark.narrow_integration
async def test_raw_event_get_by_correlation_id_returns_latest_row_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyRawEventAuditRepository(db_session)
    now = datetime(2026, 6, 3, 12, 0, tzinfo=UTC)
    older = RawEventAudit.received(
        source_system="webhook_source",
        event_type="device.batch",
        payload_sha256=hashlib.sha256(b"audit-corr-older").hexdigest(),
        payload_bytes=16,
        external_dedup_key="dedup-corr-older",
        correlation_id="corr-audit-pg-1",
        request_payload_json={"seq": 1},
        received_at_utc=now - timedelta(minutes=5),
    ).unwrap()
    newer = RawEventAudit.received(
        source_system="webhook_source",
        event_type="device.batch",
        payload_sha256=hashlib.sha256(b"audit-corr-newer").hexdigest(),
        payload_bytes=16,
        external_dedup_key="dedup-corr-newer",
        correlation_id="corr-audit-pg-1",
        request_payload_json={"seq": 2},
        received_at_utc=now,
    ).unwrap()
    assert (await repo.save(older)).is_ok
    assert (await repo.save(newer)).is_ok

    found = await repo.get_by_correlation_id("corr-audit-pg-1")
    assert found is not None
    assert found.id == newer.id
    assert await repo.get_by_id("   ") is None
    assert await repo.get_by_correlation_id("   ") is None
    assert await repo.get_by_correlation_id("corr-does-not-exist") is None


@pytest.mark.narrow_integration
async def test_raw_event_get_by_correlation_id_tie_breaks_by_id_desc_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyRawEventAuditRepository(db_session)
    same_ts = datetime(2026, 6, 3, 12, 15, tzinfo=UTC)
    first = replace(
        RawEventAudit.received(
            source_system="webhook_source",
            event_type="device.batch",
            payload_sha256=hashlib.sha256(b"tie-a").hexdigest(),
            payload_bytes=5,
            external_dedup_key="dedup-tie-a",
            correlation_id="corr-audit-tie-1",
            request_payload_json={"seq": 1},
            received_at_utc=same_ts,
        ).unwrap(),
        id="ig_raw_tie_0001",
    )
    second = replace(
        RawEventAudit.received(
            source_system="webhook_source",
            event_type="device.batch",
            payload_sha256=hashlib.sha256(b"tie-b").hexdigest(),
            payload_bytes=5,
            external_dedup_key="dedup-tie-b",
            correlation_id="corr-audit-tie-1",
            request_payload_json={"seq": 2},
            received_at_utc=same_ts,
        ).unwrap(),
        id="ig_raw_tie_0002",
    )
    assert (await repo.save(first)).is_ok
    assert (await repo.save(second)).is_ok

    found = await repo.get_by_correlation_id("corr-audit-tie-1")
    assert found is not None
    assert found.id == "ig_raw_tie_0002"


@pytest.mark.narrow_integration
async def test_database_provider_audit_log_repository_appends_lists_counts_pg(
    savepoint_db_provider: DatabaseProvider,
) -> None:
    repo = DatabaseProviderAuditLogRepository(savepoint_db_provider)
    now = datetime(2026, 6, 3, 13, 0, tzinfo=UTC)
    entry = OperatorAuditEntry.create(
        actor_subject="auditor@cell.local",
        action=PlatformAuditAction.CONNECTION_CREATE.value,
        resource_type="connection",
        resource_id="ig_con_audit_dp_1",
        reason="DatabaseProviderAuditLogRepository integration test",
        created_at_utc=now,
    )
    saved = await repo.append(entry)
    assert saved.is_ok
    dup = await repo.append(entry)
    assert dup.is_err
    assert dup.unwrap_err().code == "DUPLICATE_AUDIT_LOG_ID"

    items = await repo.list_recent(
        actor_subject="auditor@cell.local",
        resource_id="ig_con_audit_dp_1",
        from_utc=now - timedelta(minutes=1),
        to_utc=now + timedelta(minutes=1),
    )
    assert [i.id for i in items] == [entry.id]
    count = await repo.count_recent(
        actor_subject="auditor@cell.local",
        resource_id="ig_con_audit_dp_1",
    )
    assert count == 1


@pytest.mark.narrow_integration
async def test_database_provider_raw_event_get_by_correlation_id_pg(
    savepoint_db_provider: DatabaseProvider,
) -> None:
    repo = DatabaseProviderRawEventRepository(savepoint_db_provider)
    now = datetime(2026, 6, 3, 13, 30, tzinfo=UTC)
    event = RawEventAudit.received(
        source_system="webhook_dp",
        event_type="command.batch",
        payload_sha256=hashlib.sha256(b"dp-raw-corr").hexdigest(),
        payload_bytes=11,
        external_dedup_key="dedup-dp-raw-corr",
        correlation_id="corr-dp-raw-1",
        request_payload_json={"dp": True},
        received_at_utc=now,
    ).unwrap()
    assert (await repo.save(event)).is_ok
    found = await repo.get_by_correlation_id("corr-dp-raw-1")
    assert found is not None
    assert found.id == event.id
