"""Unit tests for OutageRepository mappers, deduplication, bulk upsert SQL, and CTE lease claim."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.engine import make_url

from energy_canonical import (
    OutageEvent,
    OutageRecord,
    OutageSeverity,
    OutageStatus,
)
from energy_store.repositories._validation import validate_aware_utc
from energy_store.repositories.outage_repository import (
    build_claim_overdue_outages_stmt,
    build_outage_bulk_upsert_stmt,
    deduplicate_outage_batch,
    outage_to_domain,
    outage_to_record,
)


def _sample_outage(
    ext_id: str = "ext-out-1",
    *,
    severity: OutageSeverity = OutageSeverity.FEEDER,
    service_point_id: str | None = "SP-1",
    transformer_id: str | None = "TX-1",
    feeder_id: str | None = "FDR-1",
    detected_at_utc: datetime | None = None,
) -> OutageRecord:
    return OutageRecord.open_from_event(
        OutageEvent(
            external_outage_id=ext_id,
            meter_serial="MTR-1001",
            hes_vendor="landis_gyr",
            detected_at_utc=detected_at_utc or datetime(2026, 6, 1, 12, 0, tzinfo=UTC),
            severity=severity,
            service_point_id=service_point_id,
            transformer_id=transformer_id,
            feeder_id=feeder_id,
        )
    )


@pytest.mark.unit
def test_outage_mapper_roundtrips_all_fields() -> None:
    original = _sample_outage()
    orm_rec = outage_to_record(original)
    assert outage_to_domain(orm_rec) == original


@pytest.mark.unit
def test_deduplicate_outage_batch_coalesces_topology_monotonically() -> None:
    t_early = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    t_late = datetime(2026, 6, 1, 12, 1, tzinfo=UTC)
    first = _sample_outage(
        "ext-dup",
        severity=OutageSeverity.SINGLE_METER,
        service_point_id=None,
        transformer_id="TX-1",
        feeder_id=None,
        detected_at_utc=t_late,
    )
    second = _sample_outage(
        "ext-dup",
        severity=OutageSeverity.FEEDER,
        service_point_id="SP-1",
        transformer_id=None,
        feeder_id="FDR-1",
        detected_at_utc=t_early,
    )
    deduped = deduplicate_outage_batch([first, second])
    assert len(deduped) == 1
    merged = deduped[0]
    assert merged.severity is OutageSeverity.FEEDER
    assert merged.service_point_id == "SP-1"
    assert merged.transformer_id == "TX-1"
    assert merged.feeder_id == "FDR-1"
    assert merged.detected_at_utc == t_early


@pytest.mark.unit
def test_outage_bulk_upsert_stmt_uses_coalesce_monotonic_severity() -> None:
    stmt = build_outage_bulk_upsert_stmt(
        [
            _sample_outage("ext-1", severity=OutageSeverity.SINGLE_METER),
            _sample_outage("ext-1", severity=OutageSeverity.TRANSFORMER),
            _sample_outage("ext-2"),
        ]
    )
    pg_dialect = make_url("postgresql+asyncpg://").get_dialect()()
    compiled = str(stmt.compile(dialect=pg_dialect))
    assert "ON CONFLICT (external_outage_id) DO UPDATE" in compiled
    assert "coalesce(" in compiled.lower()
    assert "CASE" in compiled
    assert "outages" in compiled


@pytest.mark.unit
def test_claim_overdue_outages_stmt_uses_atomic_cte_skip_locked() -> None:
    now = datetime(2026, 6, 1, 12, 30, tzinfo=UTC)
    stmt = build_claim_overdue_outages_stmt(
        older_than_utc=now - timedelta(minutes=10),
        escalation_workflow_id="wf-esc-1",
        now_utc=now,
        lease_expires_at_utc=now + timedelta(minutes=5),
        limit=250,
    )
    pg_dialect = make_url("postgresql+asyncpg://").get_dialect()()
    compiled = str(stmt.compile(dialect=pg_dialect))
    assert "WITH overdue_outage_candidates AS" in compiled
    assert "outages.status IN" in compiled
    assert "FOR UPDATE SKIP LOCKED" in compiled
    assert "UPDATE outages" in compiled
    assert "RETURNING" in compiled
    assert (
        OutageStatus.ESCALATING.value in compiled or "escalation_lease_expires_at_utc" in compiled
    )


@pytest.mark.unit
def test_claim_overdue_outages_stmt_rejects_invalid_limit() -> None:
    now = datetime(2026, 6, 1, 12, 30, tzinfo=UTC)
    with pytest.raises(ValueError, match="limit"):
        build_claim_overdue_outages_stmt(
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
