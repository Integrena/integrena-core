"""Unit tests for MeterEventRepository mappers, deduplication, bulk upsert SQL, and CTE lease claim."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.engine import make_url

from energy.entities.models import (
    InboundMeterEvent,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
)
from energy.entities.repositories._validation import validate_aware_utc
from energy.entities.repositories.meter_event_repository import (
    build_claim_overdue_meter_events_stmt,
    build_meter_event_bulk_upsert_stmt,
    deduplicate_meter_event_batch,
    meter_event_to_domain,
    meter_event_to_record,
)
from seedwork import JsonDict


def _sample_meter_event(
    ext_id: str = "ext-mev-1",
    *,
    event_category: MeterEventCategory = MeterEventCategory.OUTAGE,
    event_type_code: str | None = "3.26.0.85",
    severity: MeterEventSeverity = MeterEventSeverity.FEEDER,
    service_point_id: str | None = "SP-1",
    transformer_id: str | None = "TX-1",
    feeder_id: str | None = "FDR-1",
    details_json: JsonDict | None = None,
    detected_at_utc: datetime | None = None,
    meter_serial: str = "MTR-1001",
) -> MeterEvent:
    return MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id=ext_id,
            meter_serial=meter_serial,
            hes_vendor="landis_gyr",
            detected_at_utc=detected_at_utc or datetime(2026, 6, 1, 12, 0, tzinfo=UTC),
            event_category=event_category,
            event_type_code=event_type_code,
            severity=severity,
            service_point_id=service_point_id,
            transformer_id=transformer_id,
            feeder_id=feeder_id,
            details_json={"voltage_v": 0.0} if details_json is None else details_json,
        )
    ).unwrap()


@pytest.mark.unit
def test_meter_event_mapper_roundtrips_all_fields() -> None:
    t0 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    samples = (
        _sample_meter_event(),
        MeterEvent.create(
            external_event_id="ext-escalating",
            meter_serial="MTR-1002",
            hes_vendor="landis_gyr",
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.TRANSFORMER,
            status=MeterEventStatus.ESCALATING,
            detected_at_utc=t0,
            escalation_group_workflow_id="outage-esc:sweep:1",
            escalation_lease_expires_at_utc=t0 + timedelta(minutes=5),
        ).unwrap(),
        MeterEvent.create(
            external_event_id="ext-escalated",
            meter_serial="MTR-1003",
            hes_vendor="landis_gyr",
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            status=MeterEventStatus.ESCALATED,
            detected_at_utc=t0,
            escalation_group_workflow_id="outage-esc:sweep:2",
            escalated_at_utc=t0 + timedelta(minutes=2),
        ).unwrap(),
        MeterEvent.create(
            external_event_id="ext-resolved-esc",
            meter_serial="MTR-1004",
            hes_vendor="landis_gyr",
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            status=MeterEventStatus.RESOLVED,
            detected_at_utc=t0,
            escalation_group_workflow_id="outage-esc:sweep:3",
            escalated_at_utc=t0 + timedelta(minutes=2),
            resolved_at_utc=t0 + timedelta(minutes=15),
        ).unwrap(),
    )
    for original in samples:
        orm_rec = meter_event_to_record(original)
        assert meter_event_to_domain(orm_rec) == original


@pytest.mark.unit
def test_deduplicate_meter_event_batch_coalesces_topology_monotonically() -> None:
    t_early = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    t_late = datetime(2026, 6, 1, 12, 1, tzinfo=UTC)
    first = _sample_meter_event(
        "ext-dup",
        severity=MeterEventSeverity.SINGLE_METER,
        event_type_code=None,
        service_point_id=None,
        transformer_id="TX-1",
        feeder_id=None,
        details_json={"voltage_v": 0.0},
        detected_at_utc=t_late,
    )
    second = _sample_meter_event(
        "ext-dup",
        severity=MeterEventSeverity.FEEDER,
        event_type_code="3.26.0.85",
        service_point_id="SP-1",
        transformer_id=None,
        feeder_id="FDR-1",
        details_json={"rssi": -82},
        detected_at_utc=t_early,
    )
    deduped = deduplicate_meter_event_batch([first, second]).unwrap()
    assert len(deduped) == 1
    merged = deduped[0]
    assert merged.severity is MeterEventSeverity.FEEDER
    assert merged.event_type_code == "3.26.0.85"
    assert merged.service_point_id == "SP-1"
    assert merged.transformer_id == "TX-1"
    assert merged.feeder_id == "FDR-1"
    assert merged.details_json == {"voltage_v": 0.0, "rssi": -82}
    assert merged.detected_at_utc == t_early


@pytest.mark.unit
def test_deduplicate_meter_event_batch_rejects_cross_category_identity_conflict() -> None:
    outage_ev = _sample_meter_event("ext-conflict", event_category=MeterEventCategory.OUTAGE)
    tamper_ev = _sample_meter_event("ext-conflict", event_category=MeterEventCategory.TAMPER)
    res = deduplicate_meter_event_batch([outage_ev, tamper_ev])
    assert res.is_err
    assert res.unwrap_err().code == "METER_EVENT_IDENTITY_CONFLICT"


@pytest.mark.unit
def test_deduplicate_meter_event_batch_freezes_resolved_record() -> None:
    t0 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    resolved = MeterEvent.create(
        external_event_id="ext-resolved",
        meter_serial="MTR-1001",
        hes_vendor="landis_gyr",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.SINGLE_METER,
        status=MeterEventStatus.RESOLVED,
        detected_at_utc=t0,
        resolved_at_utc=t0 + timedelta(minutes=5),
        event_type_code="ORIG",
        feeder_id="FDR-ORIG",
        details_json={"voltage_v": 0.0},
    ).unwrap()
    late = _sample_meter_event(
        "ext-resolved",
        severity=MeterEventSeverity.FEEDER,
        event_type_code="MUTATED",
        feeder_id="FDR-NEW",
        details_json={"rssi": -90},
        detected_at_utc=t0 - timedelta(minutes=1),
    )
    deduped = deduplicate_meter_event_batch([resolved, late]).unwrap()
    assert deduped == [resolved]
    deduped_reversed = deduplicate_meter_event_batch([late, resolved]).unwrap()
    assert deduped_reversed == [resolved]


@pytest.mark.unit
def test_deduplicate_meter_event_batch_sorts_deterministically_by_external_id() -> None:
    deduped = deduplicate_meter_event_batch(
        [_sample_meter_event("ext-z"), _sample_meter_event("ext-a"), _sample_meter_event("ext-m")]
    ).unwrap()
    assert [r.external_event_id for r in deduped] == ["ext-a", "ext-m", "ext-z"]


@pytest.mark.unit
def test_meter_event_bulk_upsert_stmt_uses_coalesce_monotonic_severity() -> None:
    assert build_meter_event_bulk_upsert_stmt([]).unwrap_err().code == "EMPTY_METER_EVENT_BATCH"
    stmt = build_meter_event_bulk_upsert_stmt(
        [
            _sample_meter_event("ext-1", severity=MeterEventSeverity.SINGLE_METER),
            _sample_meter_event("ext-1", severity=MeterEventSeverity.TRANSFORMER),
            _sample_meter_event("ext-2"),
        ]
    ).unwrap()
    pg_dialect = make_url("postgresql+asyncpg://").get_dialect()()
    compiled = str(stmt.compile(dialect=pg_dialect))
    assert "ON CONFLICT (external_event_id) DO UPDATE" in compiled
    assert "coalesce(" in compiled.lower()
    assert "CASE" in compiled
    assert "meter_events" in compiled


@pytest.mark.unit
def test_claim_overdue_meter_events_stmt_uses_atomic_cte_skip_locked() -> None:
    now = datetime(2026, 6, 1, 12, 30, tzinfo=UTC)
    stmt = build_claim_overdue_meter_events_stmt(
        older_than_utc=now - timedelta(minutes=10),
        escalation_workflow_id="wf-esc-1",
        now_utc=now,
        lease_expires_at_utc=now + timedelta(minutes=5),
        event_category=MeterEventCategory.OUTAGE,
        limit=250,
    )
    pg_dialect = make_url("postgresql+asyncpg://").get_dialect()()
    compiled = str(stmt.compile(dialect=pg_dialect))
    assert "WITH overdue_meter_event_candidates AS" in compiled
    assert "meter_events.status IN" in compiled
    assert "meter_events.event_category =" in compiled
    assert "FOR UPDATE SKIP LOCKED" in compiled
    assert "UPDATE meter_events" in compiled
    assert "RETURNING" in compiled
    assert (
        MeterEventStatus.ESCALATING.value in compiled
        or "escalation_lease_expires_at_utc" in compiled
    )


@pytest.mark.unit
def test_claim_overdue_meter_events_stmt_rejects_invalid_limit() -> None:
    now = datetime(2026, 6, 1, 12, 30, tzinfo=UTC)
    with pytest.raises(ValueError, match="limit"):
        build_claim_overdue_meter_events_stmt(
            older_than_utc=now - timedelta(minutes=10),
            escalation_workflow_id="wf-esc-1",
            now_utc=now,
            lease_expires_at_utc=now + timedelta(minutes=5),
            limit=0,
        )


@pytest.mark.unit
def test_validate_aware_utc_rejects_naive_datetime() -> None:
    err = validate_aware_utc(datetime(2026, 1, 1, 0, 0), field_name="older_than_utc")
    assert err is not None
    assert err.code == "NAIVE_TIMESTAMP"
    assert validate_aware_utc(datetime(2026, 1, 1, 0, 0, tzinfo=UTC), field_name="ts") is None
