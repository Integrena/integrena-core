"""Narrow PostgreSQL integration tests for SqlAlchemyOpsStore listing and audit queries."""

from __future__ import annotations

from datetime import timedelta

import pytest

from api.adapters import SqlAlchemyOpsStore
from audit import OperatorAuditEntry, PlatformAuditAction
from database import DatabaseProvider

from ._pg_ops_fixtures import seeded_ops_store_data


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_sqlalchemy_ops_store_queries_pg(
    db_provider: DatabaseProvider,
) -> None:
    store = SqlAlchemyOpsStore(db_provider=db_provider)

    async with seeded_ops_store_data(db_provider) as seed:
        assert await store.ping() is True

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

        dlv_page = await store.list_deliveries(correlation_id=seed.corr_id)
        assert dlv_page.total_count == 1
        assert await store.get_delivery_by_id(seed.dlv.id) is not None

        event_page = await store.list_meter_events(meter_serial=seed.meter_serial)
        assert event_page.total_count == 1

        audit_entry = OperatorAuditEntry.create(
            actor_subject=f"ops-pg-{seed.tag}",
            action=PlatformAuditAction.DELIVERY_REPLAY.value,
            resource_type="delivery_ledger",
            resource_id=seed.dlv.id,
            reason=f"PG adapter audit verification {seed.tag}",
        )
        assert (await store.append_audit_log(audit_entry)).is_ok
        audit_page = await store.list_audit_log(resource_id=seed.dlv.id, limit=5)
        assert audit_page.total_count == 1
        assert audit_page.items[0].id == audit_entry.id

        meters_page = await store.list_meter_assets(query=seed.meter_serial)
        assert meters_page.total_count == 1
        so_page = await store.list_service_orders(query=seed.so.external_order_id)
        assert so_page.total_count == 1
        wo_page = await store.list_work_orders(query=seed.wo.external_work_order_id)
        assert wo_page.total_count == 1
