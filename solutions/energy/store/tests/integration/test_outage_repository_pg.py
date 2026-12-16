"""Narrow integration tests for SqlAlchemyOutageRepository against real PostgreSQL 16."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from energy_canonical import (
    OutageEvent,
    OutageRecord,
    OutageSeverity,
    OutageStatus,
)
from energy_store import SqlAlchemyOutageRepository


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_outage_repository_two_phase_escalation_lease_lifecycle(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyOutageRepository(db_session)
    now = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
    old_ts = now - timedelta(minutes=20)
    fresh_ts = now - timedelta(minutes=1)

    rec1 = OutageRecord.open_from_event(
        OutageEvent(
            "pg-out-1",
            "M-PG-1",
            "landis_gyr",
            old_ts,
            OutageSeverity.SINGLE_METER,
            feeder_id="FDR-PG-1",
        )
    )
    rec2 = OutageRecord.open_from_event(
        OutageEvent("pg-out-2", "M-PG-2", "itron", fresh_ts, OutageSeverity.SINGLE_METER)
    )
    upserted = (await repo.bulk_upsert([rec1, rec2])).unwrap()
    assert len(upserted) == 2

    # Idempotent upsert preserves non-null topology via COALESCE and upgrades severity monotonically
    rec1_enriched = OutageRecord.open_from_event(
        OutageEvent(
            "pg-out-1",
            "M-PG-1",
            "landis_gyr",
            old_ts,
            OutageSeverity.FEEDER,
            service_point_id="SP-PG-1",
            feeder_id=None,
        )
    )
    updated = (await repo.bulk_upsert([rec1_enriched])).unwrap()
    assert updated[0].service_point_id == "SP-PG-1"
    assert updated[0].feeder_id == "FDR-PG-1"
    assert updated[0].severity is OutageSeverity.FEEDER

    # Phase 1: Claim overdue OPEN outage into ESCALATING with lease
    claimed = (
        await repo.claim_overdue_open_outages(
            older_than_utc=now - timedelta(minutes=5),
            escalation_workflow_id="wf-esc-pg-1",
            now_utc=now,
            lease_expires_at_utc=now + timedelta(minutes=5),
            limit=50,
        )
    ).unwrap()
    assert len(claimed) == 1
    assert claimed[0].external_outage_id == "pg-out-1"
    assert claimed[0].status is OutageStatus.ESCALATING

    # Second concurrent claim while lease is active yields zero rows
    claimed_again = (
        await repo.claim_overdue_open_outages(
            older_than_utc=now - timedelta(minutes=5),
            escalation_workflow_id="wf-esc-pg-2",
            now_utc=now,
            lease_expires_at_utc=now + timedelta(minutes=5),
            limit=50,
        )
    ).unwrap()
    assert claimed_again == ()

    # Release claim (simulating transient OMS failure) returns outage to OPEN
    released = (
        await repo.release_escalation_claim(
            outage_ids=(claimed[0].id,),
            escalation_workflow_id="wf-esc-pg-1",
        )
    ).unwrap()
    assert released == 1

    # Re-claim and confirm ESCALATED
    reclaimed = (
        await repo.claim_overdue_open_outages(
            older_than_utc=now - timedelta(minutes=5),
            escalation_workflow_id="wf-esc-pg-2",
            now_utc=now,
            lease_expires_at_utc=now + timedelta(minutes=5),
            limit=50,
        )
    ).unwrap()
    assert len(reclaimed) == 1
    confirmed = (
        await repo.confirm_escalated(
            outage_ids=(reclaimed[0].id,),
            escalation_workflow_id="wf-esc-pg-2",
            escalated_at_utc=now + timedelta(seconds=2),
        )
    ).unwrap()
    assert confirmed == 1

    fetched = await repo.get_by_external_id("pg-out-1")
    assert fetched is not None
    assert fetched.status is OutageStatus.ESCALATED

    # Idempotent mark_restored preserves first restoration timestamp
    first_restore = now + timedelta(minutes=10)
    restored = (
        await repo.mark_restored(
            external_outage_id="pg-out-1",
            restored_at_utc=first_restore,
        )
    ).unwrap()
    assert restored.status is OutageStatus.RESTORED
    assert restored.restored_at_utc == first_restore

    second_restore = (
        await repo.mark_restored(
            external_outage_id="pg-out-1",
            restored_at_utc=now + timedelta(minutes=20),
        )
    ).unwrap()
    assert second_restore.restored_at_utc == first_restore


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_list_open_outage_meter_serials_excludes_restored_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyOutageRepository(db_session)
    now = datetime.now(UTC)

    open_rec = OutageRecord.open_from_event(
        OutageEvent(
            "pg-open-1",
            "MTR-OPEN-1",
            "landis_gyr",
            now - timedelta(minutes=10),
            OutageSeverity.SINGLE_METER,
        )
    )
    restored_rec = OutageRecord.open_from_event(
        OutageEvent(
            "pg-restored-1",
            "MTR-RESTORED-1",
            "landis_gyr",
            now - timedelta(minutes=20),
            OutageSeverity.SINGLE_METER,
        )
    )
    (await repo.bulk_upsert([open_rec, restored_rec])).unwrap()
    (await repo.mark_restored(external_outage_id="pg-restored-1", restored_at_utc=now)).unwrap()

    found = await repo.list_open_outage_meter_serials(
        ("MTR-OPEN-1", "MTR-RESTORED-1", "MTR-UNKNOWN", "  ")
    )
    assert found == frozenset({"MTR-OPEN-1"})
    assert await repo.list_open_outage_meter_serials(()) == frozenset()
