"""Narrow PG16 SAVEPOINT integration tests for OpsReadRepository metrics and lineage queries."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from energy.entities.models import (
    BatchManifest,
    BatchStatus,
    DeliveryMode,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
    InboundMeterEvent,
    MeterAsset,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
    ServiceOrder,
    ServiceOrderType,
    WorkOrder,
    WorkOrderPriority,
)
from energy.entities.repositories import (
    SqlAlchemyBatchManifestRepository,
    SqlAlchemyExtractionJobRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyMeterEventRepository,
    SqlAlchemyOpsReadRepository,
    SqlAlchemyServiceOrderRepository,
    SqlAlchemyWorkOrderRepository,
)


@pytest.mark.narrow_integration
async def test_ops_read_repository_aggregates_24h_metrics_pg(
    db_session: AsyncSession,
) -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    batch_repo = SqlAlchemyBatchManifestRepository(db_session)
    meter_event_repo = SqlAlchemyMeterEventRepository(db_session)
    read_repo = SqlAlchemyOpsReadRepository(db_session)

    before_metrics = await read_repo.get_24h_energy_health_metrics(
        since_utc=now - timedelta(hours=24)
    )
    batch = BatchManifest(
        id="ig_bat_ops_pg_1",
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-1",
        correlation_id="corr-ops-pg",
        bronze_uri="bronze/ops_pg.xml",
        bronze_sha256=hashlib.sha256(b"ops-pg").hexdigest(),
        bronze_bytes=6,
        raw_row_count=200,
        valid_row_count=195,
        quarantined_row_count=5,
        duplicate_row_count=0,
        status=BatchStatus.NORMALIZED,
        received_at_utc=now - timedelta(hours=2),
        normalized_at_utc=now - timedelta(hours=1),
    )
    assert (await batch_repo.save(batch)).is_ok
    event = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="ext-ops-pg-1",
            meter_serial="M-PG-1",
            hes_vendor="landis_gyr",
            detected_at_utc=now - timedelta(minutes=30),
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.TRANSFORMER,
            feeder_id="FDR-PG-1",
        )
    ).unwrap()
    escalated_outage = MeterEvent.create(
        external_event_id="ext-ops-pg-esc-1",
        meter_serial="M-PG-2",
        hes_vendor="landis_gyr",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.FEEDER,
        status=MeterEventStatus.ESCALATED,
        detected_at_utc=now - timedelta(minutes=40),
        escalation_group_workflow_id="outage-esc:pg:1",
        escalated_at_utc=now - timedelta(minutes=10),
        feeder_id="FDR-PG-1",
    ).unwrap()
    open_tamper = MeterEvent.create(
        external_event_id="ext-ops-pg-tamper-1",
        meter_serial="M-PG-3",
        hes_vendor="itron",
        event_category=MeterEventCategory.TAMPER,
        severity=MeterEventSeverity.SINGLE_METER,
        detected_at_utc=now - timedelta(minutes=20),
    ).unwrap()
    assert (await meter_event_repo.bulk_upsert([event, escalated_outage, open_tamper])).is_ok

    metrics = await read_repo.get_24h_energy_health_metrics(since_utc=now - timedelta(hours=24))
    assert metrics.raw_rows_24h >= before_metrics.raw_rows_24h + 200
    assert metrics.valid_rows_24h >= before_metrics.valid_rows_24h + 195
    assert metrics.quarantined_rows_24h >= before_metrics.quarantined_rows_24h + 5
    # open_meter_events includes OUTAGE + TAMPER (+2); open_outage_events includes OUTAGE only (+1)
    assert metrics.open_meter_events == before_metrics.open_meter_events + 2
    assert metrics.open_outage_events == before_metrics.open_outage_events + 1
    assert metrics.escalated_meter_events == before_metrics.escalated_meter_events + 1
    assert metrics.outage_events_24h == before_metrics.outage_events_24h + 2
    assert metrics.escalated_outage_events_24h == before_metrics.escalated_outage_events_24h + 1

    listed_batches = await read_repo.list_batches(
        status=BatchStatus.NORMALIZED,
        hes_vendor="landis_gyr",
        correlation_id="corr-ops-pg",
        from_utc=now - timedelta(hours=3),
        to_utc=now,
    )
    assert len(listed_batches) == 1
    assert listed_batches[0].id == batch.id
    assert (
        await read_repo.count_batches(
            status=BatchStatus.NORMALIZED,
            hes_vendor="landis_gyr",
            correlation_id="corr-ops-pg",
            from_utc=now - timedelta(hours=3),
            to_utc=now,
        )
        == 1
    )

    listed_events = await read_repo.list_meter_events(
        event_category=MeterEventCategory.OUTAGE,
        status=MeterEventStatus.OPEN,
        feeder_id="FDR-PG-1",
        meter_serial="M-PG-1",
        from_utc=now - timedelta(hours=1),
        to_utc=now,
    )
    assert len(listed_events) == 1
    assert listed_events[0].meter_serial == "M-PG-1"
    assert (
        await read_repo.count_meter_events(
            event_category=MeterEventCategory.OUTAGE,
            status=MeterEventStatus.OPEN,
            feeder_id="FDR-PG-1",
            meter_serial="M-PG-1",
            from_utc=now - timedelta(hours=1),
            to_utc=now,
        )
        == 1
    )


@pytest.mark.narrow_integration
async def test_ops_read_repository_lists_counts_lineage_lookups_pg(
    db_session: AsyncSession,
) -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    read_repo = SqlAlchemyOpsReadRepository(db_session)
    job_repo = SqlAlchemyExtractionJobRepository(db_session)
    meter_repo = SqlAlchemyMeterAssetRepository(db_session)
    so_repo = SqlAlchemyServiceOrderRepository(db_session)
    wo_repo = SqlAlchemyWorkOrderRepository(db_session)
    meter_event_repo = SqlAlchemyMeterEventRepository(db_session)

    job = ExtractionJob(
        id="ig_job_ops_pg_1",
        correlation_id="corr-ops-lineage-1",
        temporal_workflow_id="wf-ops-pg-1",
        requested_by_system="oracle_mdm",
        range_start_utc=now - timedelta(days=1),
        range_end_utc=now,
        delivery_mode=DeliveryMode.STREAMING,
        total_slices=1,
        completed_slices=0,
        failed_slices=0,
        status=ExtractionJobStatus.RUNNING,
        created_at_utc=now - timedelta(minutes=10),
    )
    slc = ExtractionSlice(
        id="ig_slc_ops_pg_1",
        job_id=job.id,
        hes_vendor="itron",
        hes_endpoint_key="itron-1",
        slice_start_utc=now - timedelta(days=1),
        slice_end_utc=now,
        meter_count=100,
        status=ExtractionSliceStatus.PENDING,
    )
    assert (await job_repo.save_job(job)).is_ok
    assert (await job_repo.save_slices((slc,))).is_ok

    meter = MeterAsset.create(
        meter_serial="M-OPS-PG-99",
        iana_timezone="America/New_York",
        effective_from_utc=now - timedelta(days=10),
        service_point_code="SP-OPS-PG-99",
    ).unwrap()
    assert (await meter_repo.upsert_scd2(meter)).is_ok

    so = ServiceOrder.create(
        external_order_id="EXT-SO-PG-1",
        order_type=ServiceOrderType.MOVE_IN,
        service_point_id="SP-OPS-PG-99",
        meter_serial="M-OPS-PG-99",
        correlation_id="corr-ops-lineage-1",
        requested_at_utc=now - timedelta(minutes=8),
    ).unwrap()
    assert (await so_repo.upsert(so)).is_ok

    wo = WorkOrder.create(
        external_work_order_id="EXT-WO-PG-1",
        service_point_id="SP-OPS-PG-99",
        work_type="METER_EXCHANGE",
        priority=WorkOrderPriority.URGENT,
        meter_serial="M-OPS-PG-99",
        correlation_id="corr-ops-lineage-1",
        created_at_utc=now - timedelta(minutes=7),
    ).unwrap()
    assert (await wo_repo.upsert(wo)).is_ok

    event = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="ext-mev-lineage-1",
            meter_serial="M-OPS-PG-99",
            service_point_id="SP-OPS-PG-99",
            hes_vendor="itron",
            detected_at_utc=now - timedelta(minutes=6),
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.SINGLE_METER,
        )
    ).unwrap()
    assert (await meter_event_repo.bulk_upsert([event])).is_ok

    jobs = await read_repo.list_extraction_jobs(
        status=ExtractionJobStatus.RUNNING,
        requested_by_system="oracle_mdm",
        hes_vendor="itron",
        from_utc=now - timedelta(hours=1),
        to_utc=now,
    )
    assert len(jobs) == 1
    assert (
        await read_repo.count_extraction_jobs(
            status=ExtractionJobStatus.RUNNING,
            requested_by_system="oracle_mdm",
            hes_vendor="itron",
            from_utc=now - timedelta(hours=1),
            to_utc=now,
        )
        == 1
    )
    assert (await read_repo.get_extraction_slice_by_id(slc.id)) is not None

    assert len(await read_repo.find_meter_assets_by_service_point("SP-OPS-PG-99")) == 1
    assert await read_repo.find_meter_assets_by_service_point(" ") == ()
    assert len(await read_repo.find_service_orders_matching("SP-OPS-PG-99")) == 1
    assert await read_repo.find_service_orders_matching("") == ()
    assert len(await read_repo.find_work_orders_matching("SP-OPS-PG-99")) == 1
    assert await read_repo.find_work_orders_matching("") == ()
    assert len(await read_repo.find_meter_events_matching("SP-OPS-PG-99")) == 1
    assert await read_repo.find_meter_events_matching("") == ()
