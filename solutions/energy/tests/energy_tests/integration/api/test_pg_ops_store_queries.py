"""Narrow PostgreSQL integration tests for SqlAlchemyEnergyOpsStore and workflow enricher."""

from __future__ import annotations

from datetime import timedelta

import pytest

from database import DatabaseProvider
from energy.api.adapters import SqlAlchemyEnergyOpsStore
from energy.api.workflow_enricher import EnergyWorkflowPipelineEnricher

from ._pg_ops_fixtures import seeded_ops_store_data


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_sqlalchemy_energy_ops_store_queries_pg(
    db_provider: DatabaseProvider,
) -> None:
    async with seeded_ops_store_data(db_provider) as (sp_provider, seed):
        store = SqlAlchemyEnergyOpsStore(db_provider=sp_provider)
        enricher = EnergyWorkflowPipelineEnricher(db_provider=sp_provider)

        metrics = await store.get_24h_health_metrics(since_utc=seed.now - timedelta(hours=24))
        assert metrics.raw_rows_24h >= 10

        batches_page = await store.list_batches(correlation_id=seed.corr_id)
        assert batches_page.total_count == 1
        assert await store.get_batch_by_id(seed.batch.id) is not None

        jobs_page = await store.list_extraction_jobs(requested_by_system="oracle_mdm")
        assert jobs_page.total_count >= 1
        assert await store.get_extraction_job_by_id(seed.job.id) is not None
        job_with_slices = await store.get_extraction_job_with_slices(seed.job.id)
        assert job_with_slices is not None
        assert len(job_with_slices[1]) == 1
        assert await store.get_extraction_job_with_slices("ig_job_missing_none") is None
        assert await store.get_extraction_slice_by_id(seed.slc.id) is not None

        event_page = await store.list_meter_events(meter_serial=seed.meter_serial)
        assert event_page.total_count == 1

        meters_page = await store.list_meter_assets(query=seed.meter_serial)
        assert meters_page.total_count == 1
        so_page = await store.list_service_orders(query=seed.so.external_order_id)
        assert so_page.total_count == 1
        wo_page = await store.list_work_orders(query=seed.wo.external_work_order_id)
        assert wo_page.total_count == 1

        ctx = await enricher.resolve_workflow_context(
            workflow_id=seed.job.temporal_workflow_id,
            workflow_type="energy.MdmHesExtractWorkflow",
            correlation_id=seed.corr_id,
        )
        assert ctx is None
        batch_records = enricher.extract_batch_records(
            deliveries=(seed.oms_dlv,),
            raw_event=None,
            workflow_type="energy.OutageBatchWorkflow",
        )
        assert len(batch_records) == 1
        assert batch_records[0].record_id == seed.meter_event.id
