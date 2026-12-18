"""Narrow PostgreSQL integration tests for SqlAlchemyEnergyOpsStore lineage and detail snapshots."""

from __future__ import annotations

import pytest

from database import DatabaseProvider
from energy.api.adapters import SqlAlchemyEnergyOpsStore

from ._pg_ops_fixtures import seeded_ops_store_data


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_sqlalchemy_energy_ops_store_reads_record_lineage_pg(
    db_provider: DatabaseProvider,
) -> None:
    async with seeded_ops_store_data(db_provider) as (sp_provider, seed):
        store = SqlAlchemyEnergyOpsStore(db_provider=sp_provider)
        empty_lineage = await store.search_lineage_snapshot("   ")
        assert empty_lineage.meter_asset is None

        sp_lineage = await store.search_lineage_snapshot(seed.sp_id)
        assert sp_lineage.meter_asset is not None
        assert sp_lineage.meter_asset.meter_serial == seed.meter_serial
        assert sp_lineage.service_order is not None
        assert sp_lineage.work_order is not None
        assert len(sp_lineage.meter_events) == 1
        assert any(d.id == seed.oms_dlv.id for d in sp_lineage.deliveries)

        # Reverse cross-link: searching by meter_event.id resolves meter_asset too
        ev_lineage = await store.search_lineage_snapshot(seed.meter_event.id)
        assert ev_lineage.meter_asset is not None
        assert ev_lineage.meter_asset.meter_serial == seed.meter_serial
        assert any(d.id == seed.oms_dlv.id for d in ev_lineage.deliveries)

        # Multi-meter feeder search does NOT arbitrarily back-fill a single meter's asset/orders
        feeder_lineage = await store.search_lineage_snapshot(f"FDR-{seed.tag}")
        assert len(feeder_lineage.meter_events) == 2
        assert feeder_lineage.meter_asset is None

        # Unmapped event cluster delivery resolves via JSONB GIN containment
        unmapped_lineage = await store.search_lineage_snapshot(seed.unmapped_event.id)
        assert any(d.id == seed.unmapped_cluster_dlv.id for d in unmapped_lineage.deliveries)

        batch_lineage = await store.search_lineage_snapshot(seed.batch.id)
        assert batch_lineage.extraction_job is not None
        assert len(batch_lineage.deliveries) == 1

        meter_detail = await store.get_record_detail_snapshot(
            entity_type="meter_asset", record_id=seed.meter_serial
        )
        assert meter_detail is not None
        assert meter_detail.meter_asset is not None
        so_detail = await store.get_record_detail_snapshot(
            entity_type="service_order", record_id=seed.so.external_order_id
        )
        assert so_detail is not None
        assert so_detail.service_order is not None
        wo_detail = await store.get_record_detail_snapshot(
            entity_type="work_order", record_id=seed.wo.external_work_order_id
        )
        assert wo_detail is not None
        assert wo_detail.work_order is not None
        event_detail = await store.get_record_detail_snapshot(
            entity_type="meter_events", record_id=seed.meter_event.external_event_id
        )
        assert event_detail is not None
        assert event_detail.meter_event is not None
        assert event_detail.meter_event.id == seed.meter_event.id
        assert any(d.id == seed.oms_dlv.id for d in event_detail.deliveries)

        assert (
            await store.get_record_detail_snapshot(entity_type="meter_asset", record_id=" ") is None
        )
        assert (
            await store.get_record_detail_snapshot(
                entity_type="meter_asset", record_id="NO-SUCH-METER"
            )
            is None
        )
        assert (
            await store.get_record_detail_snapshot(
                entity_type="unknown_type", record_id=seed.meter_serial
            )
            is None
        )
