"""Unit tests for OutageEscalationActivities two-phase lease claim, grouping, and partial-failure rollback."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from temporalio.exceptions import ApplicationError

from energy.entities.models import (
    InboundMeterEvent,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
)
from energy.workflows.activities import OutageEscalationActivities
from energy.workflows.contracts import OutageEscalationSweepInput

from ._fakes import FakeOmsPublisher, InMemoryMeterEventRepo


def _open_outage(
    ext_id: str,
    serial: str,
    vendor: str,
    detected_at_utc: datetime,
    severity: MeterEventSeverity,
    *,
    feeder_id: str | None = None,
    transformer_id: str | None = None,
) -> MeterEvent:
    return MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id=ext_id,
            meter_serial=serial,
            hes_vendor=vendor,
            detected_at_utc=detected_at_utc,
            event_category=MeterEventCategory.OUTAGE,
            severity=severity,
            feeder_id=feeder_id,
            transformer_id=transformer_id,
        )
    ).unwrap()


@pytest.mark.unit
async def test_outage_escalation_activity_groups_by_feeder_transformer_single() -> None:
    now = datetime(2026, 6, 1, 13, 0, tzinfo=UTC)
    old_ts = now - timedelta(minutes=15)
    repo = InMemoryMeterEventRepo()
    await repo.bulk_upsert(
        [
            _open_outage(
                "o1", "M1", "landis_gyr", old_ts, MeterEventSeverity.FEEDER, feeder_id="F1"
            ),
            _open_outage(
                "o2",
                "M2",
                "landis_gyr",
                old_ts,
                MeterEventSeverity.TRANSFORMER,
                transformer_id="T9",
            ),
            _open_outage("o3", "M3", "itron", old_ts, MeterEventSeverity.SINGLE_METER),
        ]
    )
    oms = FakeOmsPublisher()
    acts = OutageEscalationActivities(meter_event_repo=repo, oms_publisher=oms, clock=lambda: now)

    res = await acts.sweep_overdue_open_outages(
        OutageEscalationSweepInput(escalation_threshold_seconds=300, batch_limit=50)
    )
    assert res.claimed_count == 3
    assert res.feeder_groups_escalated == 2
    assert res.single_outages_escalated == 1
    assert len(oms.published) == 3
    assert all(r.status is MeterEventStatus.ESCALATED for r in repo.records.values())

    empty = await acts.sweep_overdue_open_outages(
        OutageEscalationSweepInput(escalation_threshold_seconds=300, batch_limit=50)
    )
    assert empty.claimed_count == 0


@pytest.mark.unit
async def test_outage_escalation_releases_unconfirmed_claims_on_partial_oms_failure() -> None:
    now = datetime(2026, 6, 1, 13, 0, tzinfo=UTC)
    old_ts = now - timedelta(minutes=15)
    repo = InMemoryMeterEventRepo()
    await repo.bulk_upsert(
        [
            _open_outage(
                "o1", "M1", "landis_gyr", old_ts, MeterEventSeverity.FEEDER, feeder_id="F1"
            ),
            _open_outage(
                "o2", "M2", "landis_gyr", old_ts, MeterEventSeverity.FEEDER, feeder_id="F2"
            ),
        ]
    )
    # Succeed on F1, fail on F2
    oms = FakeOmsPublisher(fail_after_n_calls=1)
    acts = OutageEscalationActivities(meter_event_repo=repo, oms_publisher=oms, clock=lambda: now)

    with pytest.raises(ApplicationError):
        await acts.sweep_overdue_open_outages(
            OutageEscalationSweepInput(escalation_threshold_seconds=300, batch_limit=50)
        )

    assert repo.records["o1"].status is MeterEventStatus.ESCALATED
    assert repo.records["o2"].status is MeterEventStatus.OPEN

    # Retry succeeds for the released outage without double-escalating o1
    oms.fail_after_n_calls = None
    retry_res = await acts.sweep_overdue_open_outages(
        OutageEscalationSweepInput(escalation_threshold_seconds=300, batch_limit=50)
    )
    assert retry_res.claimed_count == 1
    reloaded = await repo.get_by_external_id("o2")
    assert reloaded is not None
    assert reloaded.status is MeterEventStatus.ESCALATED


@pytest.mark.unit
async def test_outage_escalation_generates_distinct_keys_for_same_feeder_across_chunks() -> None:
    now = datetime(2026, 6, 1, 13, 0, tzinfo=UTC)
    old_ts = now - timedelta(minutes=15)
    repo = InMemoryMeterEventRepo()
    await repo.bulk_upsert(
        [
            _open_outage(
                "o1", "M1", "landis_gyr", old_ts, MeterEventSeverity.FEEDER, feeder_id="F1"
            ),
            _open_outage(
                "o2", "M2", "landis_gyr", old_ts, MeterEventSeverity.FEEDER, feeder_id="F1"
            ),
        ]
    )
    oms = FakeOmsPublisher()
    acts = OutageEscalationActivities(meter_event_repo=repo, oms_publisher=oms, clock=lambda: now)

    await acts.sweep_overdue_open_outages(
        OutageEscalationSweepInput(escalation_threshold_seconds=300, batch_limit=1)
    )
    await acts.sweep_overdue_open_outages(
        OutageEscalationSweepInput(escalation_threshold_seconds=300, batch_limit=1)
    )
    assert len(oms.published) == 2
    assert oms.published[0][0] != oms.published[1][0]


@pytest.mark.unit
async def test_outage_escalation_releases_remaining_groups_on_confirm_failure() -> None:
    now = datetime(2026, 6, 1, 13, 0, tzinfo=UTC)
    old_ts = now - timedelta(minutes=15)
    repo = InMemoryMeterEventRepo(fail_confirm=True)
    await repo.bulk_upsert(
        [
            _open_outage(
                "o1", "M1", "landis_gyr", old_ts, MeterEventSeverity.FEEDER, feeder_id="F1"
            ),
            _open_outage(
                "o2", "M2", "landis_gyr", old_ts, MeterEventSeverity.FEEDER, feeder_id="F2"
            ),
        ]
    )
    oms = FakeOmsPublisher()
    acts = OutageEscalationActivities(meter_event_repo=repo, oms_publisher=oms, clock=lambda: now)

    with pytest.raises(ApplicationError):
        await acts.sweep_overdue_open_outages(
            OutageEscalationSweepInput(escalation_threshold_seconds=300, batch_limit=50)
        )
    # Remaining group F2 must be released back to OPEN (not stranded in ESCALATING)
    reloaded_o2 = await repo.get_by_external_id("o2")
    assert reloaded_o2 is not None
    assert reloaded_o2.status is MeterEventStatus.OPEN


@pytest.mark.unit
async def test_outage_escalation_excludes_non_outage_meter_events() -> None:
    now = datetime(2026, 6, 1, 13, 0, tzinfo=UTC)
    old_ts = now - timedelta(minutes=25)
    repo = InMemoryMeterEventRepo()
    tamper = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="ext-tamper-overdue",
            meter_serial="M-TAMPER-1",
            hes_vendor="landis_gyr",
            detected_at_utc=old_ts,
            event_category=MeterEventCategory.TAMPER,
            severity=MeterEventSeverity.SINGLE_METER,
        )
    ).unwrap()
    await repo.bulk_upsert([tamper])
    oms = FakeOmsPublisher()
    acts = OutageEscalationActivities(meter_event_repo=repo, oms_publisher=oms, clock=lambda: now)

    res = await acts.sweep_overdue_open_outages(
        OutageEscalationSweepInput(escalation_threshold_seconds=300, batch_limit=50)
    )
    assert res.claimed_count == 0
    assert oms.published == []
