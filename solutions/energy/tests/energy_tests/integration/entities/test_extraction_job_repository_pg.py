"""Narrow integration tests for SqlAlchemyExtractionJobRepository against real PostgreSQL 16."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from energy.entities.models import (
    DeliveryMode,
    EnergyIdPrefix,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
)
from energy.entities.repositories import SqlAlchemyExtractionJobRepository
from seedwork import generate_id


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_extraction_job_repository_persists_slices_enforces_transitions(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyExtractionJobRepository(db_session)
    t0 = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 11, 2, 0, 0, tzinfo=UTC)

    job = ExtractionJob(
        id=generate_id(EnergyIdPrefix.EXTRACTION_JOB),
        correlation_id="corr-pg-extract-1",
        temporal_workflow_id="wf-pg-extract-1",
        requested_by_system="oracle_mdm",
        range_start_utc=t0,
        range_end_utc=t1,
        delivery_mode=DeliveryMode.STREAMING,
        total_slices=1,
        completed_slices=0,
        failed_slices=0,
        status=ExtractionJobStatus.RUNNING,
        created_at_utc=t1,
    )
    saved_job = (await repo.save_job(job)).unwrap()
    assert (await repo.get_job_by_id(saved_job.id)) == saved_job
    assert (await repo.get_job_by_correlation_id("corr-pg-extract-1")) == saved_job

    slc = ExtractionSlice(
        id=generate_id(EnergyIdPrefix.EXTRACTION_SLICE),
        job_id=saved_job.id,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-pg-1",
        slice_start_utc=t0,
        slice_end_utc=t1,
        meter_count=250,
        status=ExtractionSliceStatus.PENDING,
    )
    assert len((await repo.save_slices([slc])).unwrap()) == 1
    listed = await repo.list_slices_by_job_id(saved_job.id)
    assert len(listed) == 1
    assert listed[0].id == slc.id

    dispatched = (
        await repo.update_slice_status(
            slice_id=slc.id,
            status=ExtractionSliceStatus.DISPATCHED,
            updated_at_utc=t1 + timedelta(minutes=1),
        )
    ).unwrap()
    assert dispatched.status is ExtractionSliceStatus.DISPATCHED

    open_matches = await repo.find_open_slices_for_window(
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-pg-1",
        window_start_utc=t0 + timedelta(hours=2),
        window_end_utc=t1 - timedelta(hours=2),
        limit=50,
    )
    assert len(open_matches) == 1
    assert open_matches[0].id == slc.id

    delivered = (
        await repo.update_slice_status(
            slice_id=slc.id,
            status=ExtractionSliceStatus.DELIVERED,
            updated_at_utc=t1 + timedelta(minutes=5),
        )
    ).unwrap()
    assert delivered.status is ExtractionSliceStatus.DELIVERED

    regress = await repo.update_slice_status(
        slice_id=slc.id,
        status=ExtractionSliceStatus.DISPATCHED,
        updated_at_utc=t1 + timedelta(minutes=6),
    )
    assert regress.is_err
    assert regress.unwrap_err().code == "INVALID_EXTRACTION_SLICE_TRANSITION"

    after_close = await repo.find_open_slices_for_window(
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-pg-1",
        window_start_utc=t0,
        window_end_utc=t1,
    )
    assert after_close == ()
