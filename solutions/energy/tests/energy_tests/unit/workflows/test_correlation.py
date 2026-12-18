"""Unit tests for the 3-tier async Bronze drop correlation resolver."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from energy.entities.models import (
    DeliveryMode,
    EnergyIdPrefix,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
)
from energy.workflows.activities import resolve_inbound_batch_correlation
from energy.workflows.contracts import CorrelationTier
from seedwork import generate_id

from ._fakes import InMemoryExtractionJobRepo


def _make_job(
    corr_id: str,
    t0: datetime,
    t1: datetime,
    *,
    status: ExtractionJobStatus = ExtractionJobStatus.RUNNING,
) -> ExtractionJob:
    return ExtractionJob(
        id=generate_id(EnergyIdPrefix.EXTRACTION_JOB),
        correlation_id=corr_id,
        temporal_workflow_id=f"wf-{corr_id}",
        requested_by_system="oracle_mdm",
        range_start_utc=t0,
        range_end_utc=t1,
        delivery_mode=DeliveryMode.STREAMING,
        total_slices=1,
        completed_slices=0,
        failed_slices=0,
        status=status,
        created_at_utc=t1,
        completed_at_utc=t1 if status is not ExtractionJobStatus.RUNNING else None,
    )


@pytest.mark.unit
async def test_correlation_tier1_matches_explicit_correlation_id() -> None:
    repo = InMemoryExtractionJobRepo()
    t0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 6, 2, 0, 0, tzinfo=UTC)
    job = _make_job("corr-mdm-99", t0, t1)
    slc = ExtractionSlice(
        id=generate_id(EnergyIdPrefix.EXTRACTION_SLICE),
        job_id=job.id,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        slice_start_utc=t0,
        slice_end_utc=t1,
        meter_count=100,
        status=ExtractionSliceStatus.DISPATCHED,
    )
    await repo.save_job(job)
    await repo.save_slices([slc])

    tier1 = await resolve_inbound_batch_correlation(
        extraction_job_repo=repo,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        window_start_utc=t0,
        window_end_utc=t1,
        explicit_correlation_id="corr-mdm-99",
    )
    assert tier1.tier is CorrelationTier.EXPLICIT_CORRELATION_ID
    assert tier1.slice_id == slc.id
    assert tier1.child_workflow_id == "corr-mdm-99:hes:landis_gyr"


@pytest.mark.unit
async def test_correlation_tier1_classifies_closed_or_missing_job_as_orphaned() -> None:
    repo = InMemoryExtractionJobRepo()
    t0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 6, 2, 0, 0, tzinfo=UTC)
    closed_job = _make_job("corr-closed", t0, t1, status=ExtractionJobStatus.COMPLETED)
    await repo.save_job(closed_job)

    orphaned_closed = await resolve_inbound_batch_correlation(
        extraction_job_repo=repo,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        window_start_utc=t0,
        window_end_utc=t1,
        explicit_correlation_id="corr-closed",
    )
    assert orphaned_closed.tier is CorrelationTier.ORPHANED_CORRELATION

    orphaned_unknown = await resolve_inbound_batch_correlation(
        extraction_job_repo=repo,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        window_start_utc=t0,
        window_end_utc=t1,
        explicit_correlation_id="corr-does-not-exist",
    )
    assert orphaned_unknown.tier is CorrelationTier.ORPHANED_CORRELATION


@pytest.mark.unit
async def test_correlation_tier2_matches_open_slice_window() -> None:
    repo = InMemoryExtractionJobRepo()
    t0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 6, 2, 0, 0, tzinfo=UTC)
    job = _make_job("corr-mdm-win", t0, t1)
    slc = ExtractionSlice(
        id=generate_id(EnergyIdPrefix.EXTRACTION_SLICE),
        job_id=job.id,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        slice_start_utc=t0,
        slice_end_utc=t1,
        meter_count=100,
        status=ExtractionSliceStatus.DISPATCHED,
    )
    await repo.save_job(job)
    await repo.save_slices([slc])

    tier2 = await resolve_inbound_batch_correlation(
        extraction_job_repo=repo,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        window_start_utc=t0 + timedelta(hours=1),
        window_end_utc=t1 - timedelta(hours=1),
        explicit_correlation_id=None,
    )
    assert tier2.tier is CorrelationTier.OPEN_SLICE_WINDOW_MATCH
    assert tier2.slice_id == slc.id
    assert tier2.child_workflow_id == "corr-mdm-win:hes:landis_gyr"


@pytest.mark.unit
async def test_correlation_tier2_returns_ambiguous_when_multiple_slices_overlap() -> None:
    repo = InMemoryExtractionJobRepo()
    t0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 6, 2, 0, 0, tzinfo=UTC)
    job_a = _make_job("corr-amb-a", t0, t1)
    job_b = _make_job("corr-amb-b", t0, t1)
    await repo.save_job(job_a)
    await repo.save_job(job_b)
    await repo.save_slices(
        [
            ExtractionSlice(
                id=generate_id(EnergyIdPrefix.EXTRACTION_SLICE),
                job_id=job_a.id,
                hes_vendor="landis_gyr",
                hes_endpoint_key="lg-east",
                slice_start_utc=t0,
                slice_end_utc=t1,
                meter_count=100,
                status=ExtractionSliceStatus.DISPATCHED,
            ),
            ExtractionSlice(
                id=generate_id(EnergyIdPrefix.EXTRACTION_SLICE),
                job_id=job_b.id,
                hes_vendor="landis_gyr",
                hes_endpoint_key="lg-east",
                slice_start_utc=t0,
                slice_end_utc=t1,
                meter_count=100,
                status=ExtractionSliceStatus.DISPATCHED,
            ),
        ]
    )

    amb = await resolve_inbound_batch_correlation(
        extraction_job_repo=repo,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        window_start_utc=t0,
        window_end_utc=t1,
    )
    assert amb.tier is CorrelationTier.AMBIGUOUS_SLICE_MATCH
    assert amb.slice_id is None


@pytest.mark.unit
async def test_correlation_multi_day_contiguous_slices_resolve_unambiguously() -> None:
    repo = InMemoryExtractionJobRepo()
    d0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    d1 = datetime(2026, 6, 2, 0, 0, tzinfo=UTC)
    d2 = datetime(2026, 6, 3, 0, 0, tzinfo=UTC)
    d3 = datetime(2026, 6, 4, 0, 0, tzinfo=UTC)
    job = _make_job("corr-multiday", d0, d3)
    s1 = ExtractionSlice(
        id=generate_id(EnergyIdPrefix.EXTRACTION_SLICE),
        job_id=job.id,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        slice_start_utc=d0,
        slice_end_utc=d1,
        meter_count=100,
        status=ExtractionSliceStatus.DISPATCHED,
    )
    s2 = ExtractionSlice(
        id=generate_id(EnergyIdPrefix.EXTRACTION_SLICE),
        job_id=job.id,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        slice_start_utc=d1,
        slice_end_utc=d2,
        meter_count=100,
        status=ExtractionSliceStatus.DISPATCHED,
    )
    s3 = ExtractionSlice(
        id=generate_id(EnergyIdPrefix.EXTRACTION_SLICE),
        job_id=job.id,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        slice_start_utc=d2,
        slice_end_utc=d3,
        meter_count=100,
        status=ExtractionSliceStatus.DISPATCHED,
    )
    await repo.save_job(job)
    await repo.save_slices([s1, s2, s3])

    tier1_day2 = await resolve_inbound_batch_correlation(
        extraction_job_repo=repo,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        window_start_utc=d1,
        window_end_utc=d2,
        explicit_correlation_id="corr-multiday",
    )
    assert tier1_day2.tier is CorrelationTier.EXPLICIT_CORRELATION_ID
    assert tier1_day2.slice_id == s2.id

    tier2_partial_day2 = await resolve_inbound_batch_correlation(
        extraction_job_repo=repo,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-east",
        window_start_utc=d1,
        window_end_utc=d1 + timedelta(hours=12),
    )
    assert tier2_partial_day2.tier is CorrelationTier.OPEN_SLICE_WINDOW_MATCH
    assert tier2_partial_day2.slice_id == s2.id


@pytest.mark.unit
async def test_correlation_tier3_classifies_unsolicited_scheduled_drop() -> None:
    repo = InMemoryExtractionJobRepo()
    t0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 6, 2, 0, 0, tzinfo=UTC)
    tier3 = await resolve_inbound_batch_correlation(
        extraction_job_repo=repo,
        hes_vendor="itron",
        hes_endpoint_key="itron-west",
        window_start_utc=t0,
        window_end_utc=t1,
    )
    assert tier3.tier is CorrelationTier.UNSOLICITED_SCHEDULED_DROP
    assert tier3.slice_id is None
