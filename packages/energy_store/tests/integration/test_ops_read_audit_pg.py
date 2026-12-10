"""Narrow PG16 SAVEPOINT integration tests for AuditLogRepository and OpsReadRepository."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from canonical import (
    BatchManifest,
    BatchStatus,
    DeliveryLedgerEntry,
    DeliveryMode,
    DeliverySourceRefType,
    DeliveryStatus,
    DeliveryTransport,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
    HesVendor,
    MeterAsset,
    OperatorAuditAction,
    OperatorAuditEntry,
    OutageEvent,
    OutageRecord,
    OutageSeverity,
    OutageStatus,
    ServiceOrder,
    ServiceOrderType,
    WorkOrder,
    WorkOrderPriority,
)
from energy_store import (
    SqlAlchemyAuditLogRepository,
    SqlAlchemyBatchManifestRepository,
    SqlAlchemyDeliveryLedgerRepository,
    SqlAlchemyExtractionJobRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyOpsReadRepository,
    SqlAlchemyOutageRepository,
    SqlAlchemyServiceOrderRepository,
    SqlAlchemyWorkOrderRepository,
)


@pytest.mark.narrow_integration
async def test_audit_log_repository_appends_filters_entries_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyAuditLogRepository(db_session)
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    first = OperatorAuditEntry.create(
        actor_subject="usr_alice",
        action=OperatorAuditAction.DELIVERY_REPLAY.value,
        resource_type="delivery_ledger",
        resource_id="ig_dlv_1",
        reason="INC-100",
        metadata={"target_system": "oracle_mdm"},
        created_at_utc=now,
    )
    second = OperatorAuditEntry.create(
        actor_subject="usr_bob",
        action=OperatorAuditAction.QUARANTINE_REPROCESS.value,
        resource_type="batch_manifest",
        resource_id="ig_bat_1",
        reason="INC-101",
        created_at_utc=now + timedelta(minutes=1),
    )
    assert (await repo.append(first)).is_ok
    assert (await repo.append(second)).is_ok

    dup = await repo.append(first)
    assert dup.is_err
    assert dup.unwrap_err().code == "DUPLICATE_AUDIT_LOG_ID"

    filtered = await repo.list_recent(
        actor_subject="usr_alice", action=OperatorAuditAction.DELIVERY_REPLAY.value
    )
    assert len(filtered) == 1
    assert filtered[0].id == first.id
    assert (
        await repo.count_recent(
            actor_subject="usr_alice", action=OperatorAuditAction.DELIVERY_REPLAY.value
        )
        == 1
    )


@pytest.mark.narrow_integration
async def test_audit_log_trigger_blocks_update_delete_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyAuditLogRepository(db_session)
    entry = OperatorAuditEntry.create(
        actor_subject="usr_alice",
        action=OperatorAuditAction.DELIVERY_REPLAY.value,
        resource_type="delivery_ledger",
        resource_id="ig_dlv_immutable",
        reason="INC-IMMUTABLE",
        created_at_utc=datetime(2026, 6, 1, 12, 0, tzinfo=UTC),
    )
    assert (await repo.append(entry)).is_ok

    with pytest.raises(DBAPIError, match="append-only"):
        async with db_session.begin_nested():
            await db_session.execute(
                text("UPDATE audit_log SET reason = 'tampered' WHERE id = :id"),
                {"id": entry.id},
            )

    with pytest.raises(DBAPIError, match="append-only"):
        async with db_session.begin_nested():
            await db_session.execute(
                text("DELETE FROM audit_log WHERE id = :id"),
                {"id": entry.id},
            )


@pytest.mark.narrow_integration
async def test_ops_read_repository_aggregates_24h_metrics_pg(
    db_session: AsyncSession,
) -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    batch_repo = SqlAlchemyBatchManifestRepository(db_session)
    outage_repo = SqlAlchemyOutageRepository(db_session)
    read_repo = SqlAlchemyOpsReadRepository(db_session)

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
    outage = OutageRecord.open_from_event(
        OutageEvent(
            external_outage_id="ext-ops-pg-1",
            meter_serial="M-PG-1",
            hes_vendor="landis_gyr",
            detected_at_utc=now - timedelta(minutes=30),
            severity=OutageSeverity.TRANSFORMER,
            feeder_id="FDR-PG-1",
        )
    )
    assert (await outage_repo.bulk_upsert([outage])).is_ok

    metrics = await read_repo.get_24h_health_metrics(since_utc=now - timedelta(hours=24))
    assert metrics.raw_rows_24h >= 200
    assert metrics.valid_rows_24h >= 195
    assert metrics.quarantined_rows_24h >= 5
    assert metrics.open_outages >= 1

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

    listed_outages = await read_repo.list_outages(
        status=OutageStatus.OPEN,
        feeder_id="FDR-PG-1",
        meter_serial="M-PG-1",
        from_utc=now - timedelta(hours=1),
        to_utc=now,
    )
    assert len(listed_outages) == 1
    assert listed_outages[0].meter_serial == "M-PG-1"
    assert (
        await read_repo.count_outages(
            status=OutageStatus.OPEN,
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
    dlv_repo = SqlAlchemyDeliveryLedgerRepository(db_session)
    meter_repo = SqlAlchemyMeterAssetRepository(db_session)
    so_repo = SqlAlchemyServiceOrderRepository(db_session)
    wo_repo = SqlAlchemyWorkOrderRepository(db_session)
    outage_repo = SqlAlchemyOutageRepository(db_session)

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

    dlv_in_flight = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-ops-pg-1",
        target_system="oracle_mdm",
        transport=DeliveryTransport.OBJECT_CLAIM_CHECK,
        source_ref_type=DeliverySourceRefType.BATCH,
        source_ref_id="ig_bat_ops_pg_ref",
        correlation_id="corr-ops-lineage-1",
        payload_sha256="b" * 64,
        outbound_payload_uri="silver/ops_pg.parquet",
        record_count=10,
        created_at_utc=now - timedelta(minutes=5),
    ).unwrap()
    claimed = (
        await dlv_repo.claim_in_flight(dlv_in_flight, now_utc=now - timedelta(minutes=5))
    ).unwrap()
    failed_dlv = claimed.entry.mark_failed(
        error_code="MDM_503",
        error_detail="service unavailable",
        failed_at_utc=now - timedelta(minutes=4),
        http_status_code=503,
    ).unwrap()
    dlv = (await dlv_repo.update_final(failed_dlv)).unwrap()

    meter = MeterAsset.create(
        meter_serial="M-OPS-PG-99",
        hes_vendor=HesVendor.ITRON.value,
        hes_endpoint_key="itron-1",
        hes_device_id="DEV-OPS-99",
        iana_timezone="America/New_York",
        effective_from_utc=now - timedelta(days=10),
        service_point_id="SP-OPS-PG-99",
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

    outage = OutageRecord.open_from_event(
        OutageEvent(
            external_outage_id="ext-out-lineage-1",
            meter_serial="M-OPS-PG-99",
            service_point_id="SP-OPS-PG-99",
            hes_vendor="itron",
            detected_at_utc=now - timedelta(minutes=6),
            severity=OutageSeverity.SINGLE_METER,
        )
    )
    assert (await outage_repo.bulk_upsert([outage])).is_ok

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

    deliveries = await read_repo.list_deliveries(
        target_system="oracle_mdm",
        status=DeliveryStatus.FAILED,
        correlation_id="corr-ops-lineage-1",
        from_utc=now - timedelta(hours=1),
        to_utc=now,
    )
    assert len(deliveries) == 1
    assert (
        await read_repo.count_deliveries(
            target_system="oracle_mdm",
            status=DeliveryStatus.FAILED,
            correlation_id="corr-ops-lineage-1",
            from_utc=now - timedelta(hours=1),
            to_utc=now,
        )
        == 1
    )
    assert (await read_repo.get_delivery_by_id(dlv.id)) is not None
    assert len(await read_repo.find_deliveries_matching_query("corr-ops-lineage-1")) == 1
    assert await read_repo.find_deliveries_matching_query("  ") == ()
    assert len(await read_repo.find_meter_assets_by_service_point("SP-OPS-PG-99")) == 1
    assert await read_repo.find_meter_assets_by_service_point(" ") == ()
    assert len(await read_repo.find_service_orders_matching("SP-OPS-PG-99")) == 1
    assert await read_repo.find_service_orders_matching("") == ()
    assert len(await read_repo.find_work_orders_matching("SP-OPS-PG-99")) == 1
    assert await read_repo.find_work_orders_matching("") == ()
    assert len(await read_repo.find_outages_matching("SP-OPS-PG-99")) == 1
    assert await read_repo.find_outages_matching("") == ()
