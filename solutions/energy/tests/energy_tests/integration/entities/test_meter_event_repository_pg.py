"""Narrow integration tests for SqlAlchemyMeterEventRepository against real PostgreSQL 16."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from energy.entities.models import (
    InboundMeterEvent,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
)
from energy.entities.repositories import SqlAlchemyMeterEventRepository


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_meter_event_repository_two_phase_escalation_lease_lifecycle(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyMeterEventRepository(db_session)
    now = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
    old_ts = now - timedelta(minutes=20)
    fresh_ts = now - timedelta(minutes=1)

    rec1 = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="pg-mev-1",
            meter_serial="M-PG-1",
            hes_vendor="landis_gyr",
            detected_at_utc=old_ts,
            event_category=MeterEventCategory.OUTAGE,
            event_type_code="3.26.0.85",
            severity=MeterEventSeverity.SINGLE_METER,
            feeder_id="FDR-PG-1",
        )
    ).unwrap()
    rec2 = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="pg-mev-2",
            meter_serial="M-PG-2",
            hes_vendor="itron",
            detected_at_utc=fresh_ts,
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.SINGLE_METER,
        )
    ).unwrap()
    tamper_rec = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="pg-mev-tamper-1",
            meter_serial="M-PG-TAMPER",
            hes_vendor="itron",
            detected_at_utc=old_ts,
            event_category=MeterEventCategory.TAMPER,
            event_type_code="3.12.0.10",
            severity=MeterEventSeverity.SINGLE_METER,
            details_json={"cover_removed": True},
        )
    ).unwrap()
    upserted = (await repo.bulk_upsert([rec1, rec2, tamper_rec])).unwrap()
    assert len(upserted) == 3

    # Idempotent upsert preserves non-null topology via COALESCE and upgrades severity monotonically
    rec1_enriched = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="pg-mev-1",
            meter_serial="M-PG-1",
            hes_vendor="landis_gyr",
            detected_at_utc=old_ts,
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            service_point_id="SP-PG-1",
            feeder_id=None,
            details_json={"last_gasp": True},
        )
    ).unwrap()
    updated = (await repo.bulk_upsert([rec1_enriched])).unwrap()
    assert updated[0].service_point_id == "SP-PG-1"
    assert updated[0].feeder_id == "FDR-PG-1"
    assert updated[0].severity is MeterEventSeverity.FEEDER
    assert updated[0].event_type_code == "3.26.0.85"
    assert updated[0].details_json == {"last_gasp": True}

    # Phase 1: Claim overdue OPEN OUTAGE events only (excludes TAMPER & fresh events)
    claimed = (
        await repo.claim_overdue_open_events(
            older_than_utc=now - timedelta(minutes=5),
            escalation_workflow_id="wf-esc-pg-1",
            now_utc=now,
            lease_expires_at_utc=now + timedelta(minutes=5),
            event_category=MeterEventCategory.OUTAGE,
            limit=50,
        )
    ).unwrap()
    assert len(claimed) == 1
    assert claimed[0].external_event_id == "pg-mev-1"
    assert claimed[0].status is MeterEventStatus.ESCALATING

    # Second concurrent claim while lease is active yields zero rows
    claimed_again = (
        await repo.claim_overdue_open_events(
            older_than_utc=now - timedelta(minutes=5),
            escalation_workflow_id="wf-esc-pg-2",
            now_utc=now,
            lease_expires_at_utc=now + timedelta(minutes=5),
            event_category=MeterEventCategory.OUTAGE,
            limit=50,
        )
    ).unwrap()
    assert claimed_again == ()

    # Release claim (simulating transient OMS failure) returns event to OPEN
    released = (
        await repo.release_escalation_claim(
            event_ids=(claimed[0].id,),
            escalation_workflow_id="wf-esc-pg-1",
        )
    ).unwrap()
    assert released == 1

    # Re-claim and confirm ESCALATED
    reclaimed = (
        await repo.claim_overdue_open_events(
            older_than_utc=now - timedelta(minutes=5),
            escalation_workflow_id="wf-esc-pg-2",
            now_utc=now,
            lease_expires_at_utc=now + timedelta(minutes=5),
            event_category=MeterEventCategory.OUTAGE,
            limit=50,
        )
    ).unwrap()
    assert len(reclaimed) == 1
    confirmed = (
        await repo.confirm_escalated(
            event_ids=(reclaimed[0].id,),
            escalation_workflow_id="wf-esc-pg-2",
            escalated_at_utc=now + timedelta(seconds=2),
        )
    ).unwrap()
    assert confirmed == 1

    fetched = await repo.get_by_external_id("pg-mev-1")
    assert fetched is not None
    assert fetched.status is MeterEventStatus.ESCALATED

    # Idempotent mark_resolved preserves first resolution timestamp
    first_resolve = now + timedelta(minutes=10)
    resolved = (
        await repo.mark_resolved(
            external_event_id="pg-mev-1",
            resolved_at_utc=first_resolve,
        )
    ).unwrap()
    assert resolved.status is MeterEventStatus.RESOLVED
    assert resolved.resolved_at_utc == first_resolve

    second_resolve = (
        await repo.mark_resolved(
            external_event_id="pg-mev-1",
            resolved_at_utc=now + timedelta(minutes=20),
        )
    ).unwrap()
    assert second_resolve.resolved_at_utc == first_resolve


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_list_open_event_meter_serials_filters_by_category_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyMeterEventRepository(db_session)
    now = datetime.now(UTC)

    open_outage = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="pg-open-outage-1",
            meter_serial="MTR-OPEN-OUTAGE-1",
            hes_vendor="landis_gyr",
            detected_at_utc=now - timedelta(minutes=10),
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.SINGLE_METER,
        )
    ).unwrap()
    open_tamper = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="pg-open-tamper-1",
            meter_serial="MTR-OPEN-TAMPER-1",
            hes_vendor="landis_gyr",
            detected_at_utc=now - timedelta(minutes=15),
            event_category=MeterEventCategory.TAMPER,
            severity=MeterEventSeverity.SINGLE_METER,
        )
    ).unwrap()
    (await repo.bulk_upsert([open_outage, open_tamper])).unwrap()

    outages_only = await repo.list_open_event_meter_serials(
        ("MTR-OPEN-OUTAGE-1", "MTR-OPEN-TAMPER-1", "MTR-UNKNOWN", "  "),
        event_category=MeterEventCategory.OUTAGE,
    )
    assert outages_only == frozenset({"MTR-OPEN-OUTAGE-1"})

    all_open = await repo.list_open_event_meter_serials(
        ("MTR-OPEN-OUTAGE-1", "MTR-OPEN-TAMPER-1"),
    )
    assert all_open == frozenset({"MTR-OPEN-OUTAGE-1", "MTR-OPEN-TAMPER-1"})
    assert await repo.list_open_event_meter_serials(()) == frozenset()


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_list_open_event_meter_serials_excludes_resolved_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyMeterEventRepository(db_session)
    now = datetime.now(UTC)

    resolved_outage = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="pg-resolved-outage-1",
            meter_serial="MTR-RESOLVED-1",
            hes_vendor="landis_gyr",
            detected_at_utc=now - timedelta(minutes=20),
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.SINGLE_METER,
        )
    ).unwrap()
    (await repo.bulk_upsert([resolved_outage])).unwrap()
    (
        await repo.mark_resolved(external_event_id="pg-resolved-outage-1", resolved_at_utc=now)
    ).unwrap()

    assert (
        await repo.list_open_event_meter_serials(
            ("MTR-RESOLVED-1",), event_category=MeterEventCategory.OUTAGE
        )
        == frozenset()
    )


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_bulk_upsert_merges_details_json_non_destructively_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyMeterEventRepository(db_session)
    now = datetime.now(UTC)

    first = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="pg-merge-details-1",
            meter_serial="MTR-MERGE-1",
            hes_vendor="landis_gyr",
            detected_at_utc=now,
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.SINGLE_METER,
            details_json={"voltage_v": 0.0, "last_gasp": True},
        )
    ).unwrap()
    second = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="pg-merge-details-1",
            meter_serial="MTR-MERGE-1",
            hes_vendor="landis_gyr",
            detected_at_utc=now,
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            details_json={"rssi": -84},
        )
    ).unwrap()
    (await repo.bulk_upsert([first])).unwrap()
    updated = (await repo.bulk_upsert([second])).unwrap()
    assert updated[0].details_json == {"voltage_v": 0.0, "last_gasp": True, "rssi": -84}


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_bulk_upsert_freezes_resolved_record_columns_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyMeterEventRepository(db_session)
    now = datetime.now(UTC)

    initial = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="pg-freeze-1",
            meter_serial="MTR-FREEZE-1",
            hes_vendor="landis_gyr",
            detected_at_utc=now - timedelta(minutes=10),
            event_category=MeterEventCategory.OUTAGE,
            event_type_code="3.26.0.85",
            severity=MeterEventSeverity.SINGLE_METER,
            feeder_id="FDR-ORIG",
            details_json={"voltage_v": 0.0},
        )
    ).unwrap()
    (await repo.bulk_upsert([initial])).unwrap()
    (await repo.mark_resolved(external_event_id="pg-freeze-1", resolved_at_utc=now)).unwrap()

    late_replay = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="pg-freeze-1",
            meter_serial="MTR-FREEZE-1",
            hes_vendor="landis_gyr",
            detected_at_utc=now - timedelta(minutes=20),
            event_category=MeterEventCategory.OUTAGE,
            event_type_code="MUTATED",
            severity=MeterEventSeverity.FEEDER,
            feeder_id="FDR-MUTATED",
            details_json={"mutated": True},
        )
    ).unwrap()
    persisted = (await repo.bulk_upsert([late_replay])).unwrap()
    assert persisted[0].status is MeterEventStatus.RESOLVED
    assert persisted[0].severity is MeterEventSeverity.SINGLE_METER
    assert persisted[0].event_type_code == "3.26.0.85"
    assert persisted[0].feeder_id == "FDR-ORIG"
    assert persisted[0].details_json == {"voltage_v": 0.0}


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_bulk_upsert_rejects_cross_category_collision_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyMeterEventRepository(db_session)
    now = datetime.now(UTC)

    outage = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="pg-collision-1",
            meter_serial="MTR-COLL-1",
            hes_vendor="landis_gyr",
            detected_at_utc=now,
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.SINGLE_METER,
        )
    ).unwrap()
    (await repo.bulk_upsert([outage])).unwrap()

    colliding_tamper = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="pg-collision-1",
            meter_serial="MTR-COLL-1",
            hes_vendor="landis_gyr",
            detected_at_utc=now,
            event_category=MeterEventCategory.TAMPER,
            severity=MeterEventSeverity.FEEDER,
            details_json={"tamper": True},
        )
    ).unwrap()
    res = await repo.bulk_upsert([colliding_tamper])
    assert res.is_err
    assert res.unwrap_err().code == "METER_EVENT_IDENTITY_CONFLICT"
    stored = await repo.get_by_external_id("pg-collision-1")
    assert stored is not None
    assert stored.event_category is MeterEventCategory.OUTAGE
    assert stored.details_json is None


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_claim_overdue_open_events_reclaims_expired_lease_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyMeterEventRepository(db_session)
    now = datetime(2026, 11, 2, 12, 0, tzinfo=UTC)
    ev = MeterEvent.create(
        external_event_id="pg-lease-reclaim-1",
        meter_serial="MTR-LEASE-1",
        hes_vendor="landis_gyr",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.SINGLE_METER,
        detected_at_utc=now - timedelta(minutes=30),
    ).unwrap()
    (await repo.bulk_upsert([ev])).unwrap()

    claimed_first = (
        await repo.claim_overdue_open_events(
            older_than_utc=now - timedelta(minutes=5),
            escalation_workflow_id="wf-lease-1",
            now_utc=now,
            lease_expires_at_utc=now + timedelta(minutes=2),
            event_category=MeterEventCategory.OUTAGE,
            limit=10,
        )
    ).unwrap()
    assert len(claimed_first) == 1
    assert claimed_first[0].escalation_group_workflow_id == "wf-lease-1"

    # Once lease expires, a subsequent sweep reclaims the ESCALATING row cleanly
    after_expiry = now + timedelta(minutes=3)
    reclaimed = (
        await repo.claim_overdue_open_events(
            older_than_utc=after_expiry - timedelta(minutes=5),
            escalation_workflow_id="wf-lease-2",
            now_utc=after_expiry,
            lease_expires_at_utc=after_expiry + timedelta(minutes=5),
            event_category=MeterEventCategory.OUTAGE,
            limit=10,
        )
    ).unwrap()
    assert len(reclaimed) == 1
    assert reclaimed[0].id == claimed_first[0].id
    assert reclaimed[0].escalation_group_workflow_id == "wf-lease-2"


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_bulk_upsert_rolls_back_entire_batch_on_identity_conflict_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyMeterEventRepository(db_session)
    now = datetime(2026, 11, 2, 12, 0, tzinfo=UTC)
    existing = MeterEvent.create(
        external_event_id="pg-atomic-existing",
        meter_serial="MTR-ATOMIC-1",
        hes_vendor="landis_gyr",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.SINGLE_METER,
        detected_at_utc=now,
    ).unwrap()
    (await repo.bulk_upsert([existing])).unwrap()

    valid_sibling = MeterEvent.create(
        external_event_id="pg-atomic-sibling",
        meter_serial="MTR-ATOMIC-2",
        hes_vendor="landis_gyr",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.SINGLE_METER,
        detected_at_utc=now,
    ).unwrap()
    colliding_serial = MeterEvent.create(
        external_event_id="pg-atomic-existing",
        meter_serial="MTR-OTHER-SERIAL",
        hes_vendor="landis_gyr",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.FEEDER,
        detected_at_utc=now,
    ).unwrap()
    res = await repo.bulk_upsert([valid_sibling, colliding_serial])
    assert res.is_err
    assert res.unwrap_err().code == "METER_EVENT_IDENTITY_CONFLICT"
    # SAVEPOINT rollback ensures valid_sibling was not partially committed
    assert await repo.get_by_external_id("pg-atomic-sibling") is None


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_confirm_escalated_enforces_workflow_fencing_token_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyMeterEventRepository(db_session)
    now = datetime(2026, 11, 2, 12, 0, tzinfo=UTC)
    ev = MeterEvent.create(
        external_event_id="pg-fence-1",
        meter_serial="MTR-FENCE-1",
        hes_vendor="landis_gyr",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.SINGLE_METER,
        detected_at_utc=now - timedelta(minutes=20),
    ).unwrap()
    (await repo.bulk_upsert([ev])).unwrap()
    claimed = (
        await repo.claim_overdue_open_events(
            older_than_utc=now - timedelta(minutes=5),
            escalation_workflow_id="wf-owner",
            now_utc=now,
            lease_expires_at_utc=now + timedelta(minutes=5),
            event_category=MeterEventCategory.OUTAGE,
            limit=10,
        )
    ).unwrap()
    wrong_wf = (
        await repo.confirm_escalated(
            event_ids=(claimed[0].id,),
            escalation_workflow_id="wf-stale-other",
            escalated_at_utc=now + timedelta(seconds=5),
        )
    ).unwrap()
    assert wrong_wf == 0
    stored = await repo.get_by_external_id("pg-fence-1")
    assert stored is not None
    assert stored.status is MeterEventStatus.ESCALATING


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_confirm_escalated_clamps_clock_skew_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyMeterEventRepository(db_session)
    det_ts = datetime(2026, 11, 2, 12, 0, 5, tzinfo=UTC)
    ev = MeterEvent.create(
        external_event_id="pg-skew-1",
        meter_serial="MTR-SKEW-1",
        hes_vendor="landis_gyr",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.SINGLE_METER,
        detected_at_utc=det_ts,
    ).unwrap()
    (await repo.bulk_upsert([ev])).unwrap()
    claimed = (
        await repo.claim_overdue_open_events(
            older_than_utc=det_ts,
            escalation_workflow_id="wf-skew",
            now_utc=det_ts,
            lease_expires_at_utc=det_ts + timedelta(minutes=5),
            event_category=MeterEventCategory.OUTAGE,
            limit=10,
        )
    ).unwrap()
    # Simulate 2-second NTP backward skew on worker after OMS delivery succeeded
    skewed_esc_ts = det_ts - timedelta(seconds=2)
    confirmed = (
        await repo.confirm_escalated(
            event_ids=(claimed[0].id,),
            escalation_workflow_id="wf-skew",
            escalated_at_utc=skewed_esc_ts,
        )
    ).unwrap()
    assert confirmed == 1
    stored = await repo.get_by_external_id("pg-skew-1")
    assert stored is not None
    assert stored.status is MeterEventStatus.ESCALATED
    assert stored.escalated_at_utc == det_ts
