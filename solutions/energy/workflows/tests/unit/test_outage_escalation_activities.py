"""Unit tests for OutageEscalationActivities two-phase lease claim, grouping, and partial-failure rollback."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from temporalio.exceptions import ApplicationError

from energy_canonical import (
    OutageEvent,
    OutageRecord,
    OutageSeverity,
    OutageStatus,
)
from energy_workflows.activities import OutageEscalationActivities
from energy_workflows.contracts import OutageEscalationSweepInput

from .._fakes import FakeOmsPublisher, InMemoryOutageRepo


@pytest.mark.unit
async def test_outage_escalation_activity_groups_by_feeder_transformer_single() -> None:
    now = datetime(2026, 6, 1, 13, 0, tzinfo=UTC)
    old_ts = now - timedelta(minutes=15)
    repo = InMemoryOutageRepo()
    await repo.bulk_upsert(
        [
            OutageRecord.open_from_event(
                OutageEvent("o1", "M1", "landis_gyr", old_ts, OutageSeverity.FEEDER, feeder_id="F1")
            ),
            OutageRecord.open_from_event(
                OutageEvent(
                    "o2",
                    "M2",
                    "landis_gyr",
                    old_ts,
                    OutageSeverity.TRANSFORMER,
                    transformer_id="T9",
                )
            ),
            OutageRecord.open_from_event(
                OutageEvent("o3", "M3", "itron", old_ts, OutageSeverity.SINGLE_METER)
            ),
        ]
    )
    oms = FakeOmsPublisher()
    acts = OutageEscalationActivities(outage_repo=repo, oms_publisher=oms, clock=lambda: now)

    res = await acts.sweep_overdue_open_outages(
        OutageEscalationSweepInput(escalation_threshold_seconds=300, batch_limit=50)
    )
    assert res.claimed_count == 3
    assert res.feeder_groups_escalated == 2
    assert res.single_outages_escalated == 1
    assert len(oms.published) == 3
    assert all(r.status is OutageStatus.ESCALATED for r in repo.records.values())

    empty = await acts.sweep_overdue_open_outages(
        OutageEscalationSweepInput(escalation_threshold_seconds=300, batch_limit=50)
    )
    assert empty.claimed_count == 0


@pytest.mark.unit
async def test_outage_escalation_releases_unconfirmed_claims_on_partial_oms_failure() -> None:
    now = datetime(2026, 6, 1, 13, 0, tzinfo=UTC)
    old_ts = now - timedelta(minutes=15)
    repo = InMemoryOutageRepo()
    await repo.bulk_upsert(
        [
            OutageRecord.open_from_event(
                OutageEvent("o1", "M1", "landis_gyr", old_ts, OutageSeverity.FEEDER, feeder_id="F1")
            ),
            OutageRecord.open_from_event(
                OutageEvent("o2", "M2", "landis_gyr", old_ts, OutageSeverity.FEEDER, feeder_id="F2")
            ),
        ]
    )
    # Succeed on F1, fail on F2
    oms = FakeOmsPublisher(fail_after_n_calls=1)
    acts = OutageEscalationActivities(outage_repo=repo, oms_publisher=oms, clock=lambda: now)

    with pytest.raises(ApplicationError):
        await acts.sweep_overdue_open_outages(
            OutageEscalationSweepInput(escalation_threshold_seconds=300, batch_limit=50)
        )

    assert repo.records["o1"].status is OutageStatus.ESCALATED
    assert repo.records["o2"].status is OutageStatus.OPEN

    # Retry succeeds for the released outage without double-escalating o1
    oms.fail_after_n_calls = None
    retry_res = await acts.sweep_overdue_open_outages(
        OutageEscalationSweepInput(escalation_threshold_seconds=300, batch_limit=50)
    )
    assert retry_res.claimed_count == 1
    reloaded = await repo.get_by_external_id("o2")
    assert reloaded is not None
    assert reloaded.status is OutageStatus.ESCALATED


@pytest.mark.unit
async def test_outage_escalation_generates_distinct_keys_for_same_feeder_across_chunks() -> None:
    now = datetime(2026, 6, 1, 13, 0, tzinfo=UTC)
    old_ts = now - timedelta(minutes=15)
    repo = InMemoryOutageRepo()
    await repo.bulk_upsert(
        [
            OutageRecord.open_from_event(
                OutageEvent("o1", "M1", "landis_gyr", old_ts, OutageSeverity.FEEDER, feeder_id="F1")
            ),
            OutageRecord.open_from_event(
                OutageEvent("o2", "M2", "landis_gyr", old_ts, OutageSeverity.FEEDER, feeder_id="F1")
            ),
        ]
    )
    oms = FakeOmsPublisher()
    acts = OutageEscalationActivities(outage_repo=repo, oms_publisher=oms, clock=lambda: now)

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
    repo = InMemoryOutageRepo(fail_confirm=True)
    await repo.bulk_upsert(
        [
            OutageRecord.open_from_event(
                OutageEvent("o1", "M1", "landis_gyr", old_ts, OutageSeverity.FEEDER, feeder_id="F1")
            ),
            OutageRecord.open_from_event(
                OutageEvent("o2", "M2", "landis_gyr", old_ts, OutageSeverity.FEEDER, feeder_id="F2")
            ),
        ]
    )
    oms = FakeOmsPublisher()
    acts = OutageEscalationActivities(outage_repo=repo, oms_publisher=oms, clock=lambda: now)

    with pytest.raises(ApplicationError):
        await acts.sweep_overdue_open_outages(
            OutageEscalationSweepInput(escalation_threshold_seconds=300, batch_limit=50)
        )
    # Remaining group F2 must be released back to OPEN (not stranded in ESCALATING)
    reloaded_o2 = await repo.get_by_external_id("o2")
    assert reloaded_o2 is not None
    assert reloaded_o2.status is OutageStatus.OPEN
