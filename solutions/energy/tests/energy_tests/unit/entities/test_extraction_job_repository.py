"""Unit tests for ExtractionJobRepository mappers, window SQL builder, and slice state transitions."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from sqlalchemy.engine import make_url

from energy.entities.models import (
    ALLOWED_EXTRACTION_SLICE_TRANSITIONS,
    DeliveryMode,
    EnergyIdPrefix,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
)
from energy.entities.repositories.extraction_job_repository import (
    apply_slice_status_update,
    build_open_slices_window_stmt,
    extraction_job_to_domain,
    extraction_job_to_record,
    extraction_slice_to_domain,
    extraction_slice_to_record,
)
from seedwork import generate_id


@pytest.mark.unit
def test_extraction_job_mapper_roundtrips_all_fields() -> None:
    job = ExtractionJob(
        id=generate_id(EnergyIdPrefix.EXTRACTION_JOB),
        correlation_id="corr-mdm-1",
        temporal_workflow_id="wf-mdm-1",
        requested_by_system="oracle_mdm",
        range_start_utc=datetime(2026, 5, 1, 0, 0, tzinfo=UTC),
        range_end_utc=datetime(2026, 5, 2, 0, 0, tzinfo=UTC),
        delivery_mode=DeliveryMode.STREAMING,
        total_slices=4,
        completed_slices=2,
        failed_slices=0,
        status=ExtractionJobStatus.RUNNING,
        created_at_utc=datetime(2026, 5, 2, 1, 0, tzinfo=UTC),
    )
    assert extraction_job_to_domain(extraction_job_to_record(job)) == job


@pytest.mark.unit
def test_extraction_slice_mapper_normalizes_vendor_lowercase() -> None:
    slc = ExtractionSlice(
        id=generate_id(EnergyIdPrefix.EXTRACTION_SLICE),
        job_id=generate_id(EnergyIdPrefix.EXTRACTION_JOB),
        hes_vendor="ITRON",
        hes_endpoint_key="itron-north",
        slice_start_utc=datetime(2026, 5, 1, 0, 0, tzinfo=UTC),
        slice_end_utc=datetime(2026, 5, 2, 0, 0, tzinfo=UTC),
        meter_count=500,
        status=ExtractionSliceStatus.DISPATCHED,
        dispatched_at_utc=datetime(2026, 5, 2, 1, 5, tzinfo=UTC),
    )
    mapped = extraction_slice_to_domain(extraction_slice_to_record(slc))
    assert mapped.hes_vendor == "itron"
    assert mapped.meter_count == 500


@pytest.mark.unit
def test_open_slices_window_stmt_filters_vendor_endpoint_with_limit() -> None:
    stmt = build_open_slices_window_stmt(
        hes_vendor="Landis_Gyr",
        hes_endpoint_key="lg-prod-1",
        window_start_utc=datetime(2026, 5, 1, 0, 0, tzinfo=UTC),
        window_end_utc=datetime(2026, 5, 2, 0, 0, tzinfo=UTC),
        limit=100,
    )
    pg_dialect = make_url("postgresql+asyncpg://").get_dialect()()
    compiled = str(stmt.compile(dialect=pg_dialect))
    assert "extraction_slices" in compiled
    assert "hes_vendor" in compiled
    assert "hes_endpoint_key" in compiled
    assert "LIMIT" in compiled
    assert "slice_start_utc <" in compiled
    assert "slice_end_utc >" in compiled

    with pytest.raises(ValueError, match="limit"):
        build_open_slices_window_stmt(
            hes_vendor="Landis_Gyr",
            hes_endpoint_key="lg-prod-1",
            window_start_utc=datetime(2026, 5, 1, 0, 0, tzinfo=UTC),
            window_end_utc=datetime(2026, 5, 2, 0, 0, tzinfo=UTC),
            limit=0,
        )


@pytest.mark.unit
def test_open_slices_window_stmt_rejects_naive_or_inverted_range() -> None:
    t0 = datetime(2026, 5, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 5, 2, 0, 0, tzinfo=UTC)
    with pytest.raises(ValueError, match="timezone-aware"):
        build_open_slices_window_stmt(
            hes_vendor="itron",
            hes_endpoint_key="ep1",
            window_start_utc=datetime(2026, 5, 1, 0, 0),
            window_end_utc=t1,
        )
    with pytest.raises(ValueError, match="window_end_utc"):
        build_open_slices_window_stmt(
            hes_vendor="itron",
            hes_endpoint_key="ep1",
            window_start_utc=t1,
            window_end_utc=t0,
        )


@pytest.mark.unit
def test_apply_slice_status_update_enforces_terminal_delivered_invariant() -> None:
    assert ALLOWED_EXTRACTION_SLICE_TRANSITIONS[ExtractionSliceStatus.DELIVERED] == frozenset()
    slc = ExtractionSlice(
        id=generate_id(EnergyIdPrefix.EXTRACTION_SLICE),
        job_id=generate_id(EnergyIdPrefix.EXTRACTION_JOB),
        hes_vendor="siemens",
        hes_endpoint_key="eip-1",
        slice_start_utc=datetime(2026, 5, 1, 0, 0, tzinfo=UTC),
        slice_end_utc=datetime(2026, 5, 2, 0, 0, tzinfo=UTC),
        meter_count=10,
        status=ExtractionSliceStatus.PENDING,
    )
    orm_rec = extraction_slice_to_record(slc)
    disp_ts = datetime(2026, 5, 2, 2, 0, tzinfo=UTC)
    err_disp = apply_slice_status_update(
        orm_rec,
        status=ExtractionSliceStatus.DISPATCHED,
        batch_manifest_id=None,
        error_code=None,
        error_detail=None,
        updated_at_utc=disp_ts,
    )
    assert err_disp is None
    assert orm_rec.dispatched_at_utc == disp_ts

    # Idempotent RECEIVED -> RECEIVED retry succeeds
    err_recv_1 = apply_slice_status_update(
        orm_rec,
        status=ExtractionSliceStatus.RECEIVED,
        batch_manifest_id="ig_bat_123",
        error_code=None,
        error_detail=None,
        updated_at_utc=disp_ts,
    )
    assert err_recv_1 is None
    err_recv_2 = apply_slice_status_update(
        orm_rec,
        status=ExtractionSliceStatus.RECEIVED,
        batch_manifest_id="ig_bat_123",
        error_code=None,
        error_detail=None,
        updated_at_utc=disp_ts,
    )
    assert err_recv_2 is None

    done_ts = datetime(2026, 5, 2, 3, 0, tzinfo=UTC)
    err_done = apply_slice_status_update(
        orm_rec,
        status=ExtractionSliceStatus.DELIVERED,
        batch_manifest_id="ig_bat_123",
        error_code=None,
        error_detail=None,
        updated_at_utc=done_ts,
    )
    assert err_done is None
    assert orm_rec.batch_manifest_id == "ig_bat_123"
    assert orm_rec.completed_at_utc == done_ts

    # Attempting to regress DELIVERED -> DISPATCHED must fail!
    err_regress = apply_slice_status_update(
        orm_rec,
        status=ExtractionSliceStatus.DISPATCHED,
        batch_manifest_id=None,
        error_code=None,
        error_detail=None,
        updated_at_utc=done_ts,
    )
    assert err_regress is not None
    assert err_regress.code == "INVALID_EXTRACTION_SLICE_TRANSITION"
