"""Narrow PostgreSQL integration tests for API DatabaseProvider adapters."""

from __future__ import annotations

import hashlib
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
from sqlalchemy import text

from api.adapters import (
    DatabaseProviderReplayLedgerAdapter,
    SqlAlchemyOpsStore,
)
from audit import (
    DatabaseProviderRawEventRepository,
    OperatorAuditEntry,
    PlatformAuditAction,
    RawEventAudit,
)
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    DatabaseProviderConnectionRepository,
    DatabaseProviderSyncRunRepository,
    SyncMode,
    SyncRun,
    SyncTriggerType,
)
from database import DatabaseProvider
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryTransport,
    SqlAlchemyDeliveryLedgerRepository,
)
from energy_canonical import (
    BatchManifest,
    CanonicalSyncEntityType,
    ConnectionCategory,
    DeliveryMode,
    DeliverySourceRefType,
    EnergyIdPrefix,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
    InboundMeterEvent,
    MeterAsset,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterLifecycleStatus,
    ServiceOrder,
    ServiceOrderStatus,
    ServiceOrderType,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderStatus,
)
from energy_store import (
    SqlAlchemyBatchManifestRepository,
    SqlAlchemyExtractionJobRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyMeterEventRepository,
    SqlAlchemyServiceOrderRepository,
    SqlAlchemyWorkOrderRepository,
)
from replay import REPLAY_ID_PREFIX, ReplayAuditRecord, ReplayStage, ReplayStatus, ReplayTargetType
from seedwork import generate_id


@pytest_asyncio.fixture
async def db_provider() -> AsyncIterator[DatabaseProvider]:
    url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
    provider = DatabaseProvider.from_url(url)
    try:
        yield provider
    finally:
        await provider.close()


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_database_provider_connection_stores_pg(
    db_provider: DatabaseProvider,
) -> None:
    conn_store = DatabaseProviderConnectionRepository(db_provider)
    run_store = DatabaseProviderSyncRunRepository(db_provider)
    raw_store = DatabaseProviderRawEventRepository(db_provider)
    tag = generate_id(EnergyIdPrefix.BATCH_MANIFEST)[-10:]
    now = datetime.now(UTC)

    spec = ConnectionSpec.create(
        slug=f"api-pg-{tag}",
        name=f"API PG Conn {tag}",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url=f"https://sap-{tag}.utility.internal/api",
        auth_type=ConnectionAuthType.API_KEY,
        secret_ref=f"sap_key_{tag}",
        now_utc=now,
    ).unwrap()
    raw_payload = f'{{"tag":"{tag}"}}'.encode()
    raw_event = RawEventAudit.received(
        source_system="sap_isu",
        event_type="webhook.push",
        payload_sha256=hashlib.sha256(raw_payload).hexdigest(),
        payload_bytes=len(raw_payload),
        request_payload_json={"tag": tag},
        external_dedup_key=f"dedup-{tag}",
        received_at_utc=now,
    ).unwrap()

    saved_conn_id: str | None = None
    try:
        saved_conn = (await conn_store.save_connection(spec)).unwrap()
        saved_conn_id = saved_conn.id
        assert (await conn_store.get_by_id(saved_conn.id)) is not None
        assert (await conn_store.get_by_slug(saved_conn.slug)) is not None
        assert any(c.id == saved_conn.id for c in await conn_store.list_connections())

        entity = ConnectionEntityConfig.create(
            connection_id=saved_conn.id,
            source_entity_name="MeterAssets",
            canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
            sync_mode=SyncMode.MANUAL,
            now_utc=now,
        ).unwrap()
        saved_entity = (await conn_store.save_entity(entity)).unwrap()
        assert (await conn_store.get_entity_by_id(saved_entity.id)) is not None
        assert len(await conn_store.list_entities(saved_conn.id)) == 1
        assert any(e.id == saved_entity.id for e in await conn_store.list_all_entities())

        prog = await conn_store.record_entity_sync_progress(
            entity_id=saved_entity.id,
            checkpoint_cursor="cur-api-1",
            records_synced_delta=4,
            synced_at_utc=now,
        )
        assert prog.is_ok
        assert prog.unwrap().total_records_synced == 4

        missing_prog = await conn_store.record_entity_sync_progress(
            entity_id="ig_ent_missing_rollback",
            checkpoint_cursor="cur-x",
            records_synced_delta=1,
            synced_at_utc=now,
        )
        assert missing_prog.is_err

        run = SyncRun.queued(
            connection_entity_id=saved_entity.id,
            trigger_type=SyncTriggerType.MANUAL,
            correlation_id=f"corr-run-{tag}",
            temporal_workflow_id=f"wf-run-{tag}",
            now_utc=now,
        )
        saved_run = (await run_store.save_run(run)).unwrap()
        assert (await run_store.get_run_by_id(saved_run.id)) is not None
        assert len(await run_store.list_runs_by_connection(saved_conn.id)) == 1
        assert await run_store.count_runs_by_connection(saved_conn.id) == 1

        saved_raw = (await raw_store.save(raw_event)).unwrap()
        assert (await raw_store.get_by_id(saved_raw.id)) is not None
        assert (await raw_store.get_by_sha256(saved_raw.payload_sha256)) is not None
        assert (
            await raw_store.get_by_dedup_key(
                source_system="sap_isu",
                event_type="webhook.push",
                external_dedup_key=f"dedup-{tag}",
            )
            is not None
        )

        assert (await conn_store.delete_entity(saved_entity.id)).unwrap() is True
        assert (await conn_store.delete_connection(saved_conn.id)).unwrap() is True
        saved_conn_id = None
    finally:
        async with db_provider.session() as cleanup:
            if saved_conn_id is not None:
                await cleanup.execute(
                    text("DELETE FROM connections WHERE id = :cid"), {"cid": saved_conn_id}
                )
            await cleanup.execute(
                text("DELETE FROM raw_event_audit WHERE id = :rid"), {"rid": raw_event.id}
            )
            await cleanup.commit()


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_database_provider_replay_ledger_adapter_lifecycle_pg(
    db_provider: DatabaseProvider,
) -> None:
    adapter = DatabaseProviderReplayLedgerAdapter(db_provider=db_provider)
    tag = generate_id(EnergyIdPrefix.BATCH_MANIFEST)[-10:]
    replay_id = generate_id(REPLAY_ID_PREFIX)
    idem_key = f"idem-api-pg-{tag}"
    now = datetime.now(UTC)
    record = ReplayAuditRecord(
        id=replay_id,
        idempotency_key=idem_key,
        target_type=ReplayTargetType.BATCH,
        target_id=f"ig_bat_{tag}",
        target_stage=ReplayStage.STAGE_1_BRONZE_RAW,
        trace_id=f"trc-api-{tag}",
        parent_trace_id=f"trc-parent-{tag}",
        actor="usr_admin",
        reason="PG adapter verification",
        payload_sha256=hashlib.sha256(f"replay-{tag}".encode()).hexdigest(),
        affected_records=10,
        status=ReplayStatus.INITIATED,
        created_at=now,
    )
    try:
        created = await adapter.create_record(record)
        assert created.is_ok
        loaded = await adapter.get_by_idempotency_key(idem_key)
        assert loaded is not None
        assert loaded.id == replay_id

        await adapter.mark_status(
            replay_id,
            status=ReplayStatus.COMPLETED,
            error_message=None,
        )
        updated = await adapter.get_by_idempotency_key(idem_key)
        assert updated is not None
        assert updated.status is ReplayStatus.COMPLETED
    finally:
        async with db_provider.session() as cleanup:
            await cleanup.execute(
                text("DELETE FROM replay_ledger WHERE id = :rid"), {"rid": replay_id}
            )
            await cleanup.commit()


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_sqlalchemy_ops_store_reads_record_lineage_pg(
    db_provider: DatabaseProvider,
) -> None:
    store = SqlAlchemyOpsStore(db_provider=db_provider)
    tag = generate_id(EnergyIdPrefix.BATCH_MANIFEST)[-10:]
    now = datetime.now(UTC)
    corr_id = f"corr-ops-{tag}"
    meter_serial = f"MTR-OPS-{tag}"
    sp_id = f"SP-OPS-{tag}"
    batch_id = generate_id(EnergyIdPrefix.BATCH_MANIFEST)
    sha = hashlib.sha256(f"bronze-{tag}".encode()).hexdigest()

    meter = MeterAsset(
        id=generate_id(EnergyIdPrefix.METER_ASSET),
        meter_serial=meter_serial,
        service_point_code=sp_id,
        manufacturer="Landis+Gyr",
        model_code="E650",
        iana_timezone="UTC",
        lifecycle_status=MeterLifecycleStatus.ENERGIZED,
        effective_from_utc=now,
    )
    batch = BatchManifest.received(
        batch_id=batch_id,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-ops",
        bronze_uri=f"bronze/landis_gyr/{batch_id}.xml",
        bronze_sha256=sha,
        bronze_bytes=64,
        raw_row_count=10,
        received_at_utc=now,
        correlation_id=corr_id,
    ).unwrap()
    job = ExtractionJob(
        id=generate_id(EnergyIdPrefix.EXTRACTION_JOB),
        correlation_id=corr_id,
        temporal_workflow_id=f"mdm-extract:{corr_id}",
        requested_by_system="oracle_mdm",
        range_start_utc=now - timedelta(hours=2),
        range_end_utc=now,
        delivery_mode=DeliveryMode.STREAMING,
        total_slices=1,
        completed_slices=0,
        failed_slices=0,
        status=ExtractionJobStatus.RUNNING,
        created_at_utc=now,
    )
    slc = ExtractionSlice(
        id=generate_id(EnergyIdPrefix.EXTRACTION_SLICE),
        job_id=job.id,
        hes_vendor="landis_gyr",
        hes_endpoint_key="lg-ops",
        slice_start_utc=now - timedelta(hours=2),
        slice_end_utc=now,
        meter_count=10,
        status=ExtractionSliceStatus.PENDING,
        batch_manifest_id=batch.id,
    )
    dlv = DeliveryLedgerEntry.in_flight(
        idempotency_key=f"idem-ops-dlv-{tag}",
        target_system="oracle_mdm",
        transport=DeliveryTransport.OBJECT_CLAIM_CHECK,
        source_ref_type=DeliverySourceRefType.BATCH,
        source_ref_id=batch.id,
        payload_sha256=sha,
        outbound_payload_uri=f"silver/landis_gyr/{batch_id}.parquet",
        record_count=10,
        correlation_id=corr_id,
        created_at_utc=now,
    ).unwrap()
    meter_event = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id=f"ext-mev-{tag}",
            meter_serial=meter_serial,
            hes_vendor="landis_gyr",
            service_point_id=sp_id,
            feeder_id=f"FDR-{tag}",
            transformer_id=f"TX-{tag}",
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.TRANSFORMER,
            detected_at_utc=now,
        )
    ).unwrap()
    meter_event_peer = MeterEvent.create(
        external_event_id=f"ext-mev-peer-{tag}",
        meter_serial=f"MTR-PEER-{tag}",
        hes_vendor="landis_gyr",
        feeder_id=f"FDR-{tag}",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.FEEDER,
        detected_at_utc=now,
    ).unwrap()
    unmapped_event = MeterEvent.create(
        external_event_id=f"ext-mev-unmapped-{tag}",
        meter_serial=f"MTR-UNMAPPED-{tag}",
        hes_vendor="landis_gyr",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.SINGLE_METER,
        detected_at_utc=now,
    ).unwrap()
    unmapped_cluster_dlv = DeliveryLedgerEntry.in_flight(
        idempotency_key=f"idem-ops-unmapped-{tag}",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER,
        source_ref_id=f"cluster:unmapped:1:{tag[:8]}",
        payload_sha256=sha,
        request_payload_json={
            "clusterRefId": f"cluster:unmapped:1:{tag[:8]}",
            "count": 1,
            "outages": [
                {
                    "outageId": unmapped_event.id,
                    "externalOutageId": unmapped_event.external_event_id,
                    "meterSerial": unmapped_event.meter_serial,
                }
            ],
        },
        record_count=1,
        correlation_id=f"batch-unmapped-{tag}",
        created_at_utc=now,
    ).unwrap()
    oms_dlv = DeliveryLedgerEntry.in_flight(
        idempotency_key=f"idem-ops-oms-{tag}",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER,
        source_ref_id=f"FDR-{tag}",
        payload_sha256=sha,
        request_payload_json={
            "clusterRefId": f"FDR-{tag}",
            "count": 1,
            "outages": [
                {
                    "outageId": meter_event.id,
                    "externalOutageId": meter_event.external_event_id,
                    "meterSerial": meter_serial,
                }
            ],
        },
        record_count=1,
        correlation_id=f"batch-{tag}",
        created_at_utc=now,
    ).unwrap()
    so = ServiceOrder.create(
        external_order_id=f"CIS-SO-{tag}",
        service_point_id=sp_id,
        order_type=ServiceOrderType.REMOTE_CONNECT,
        status=ServiceOrderStatus.DISPATCHED,
        requested_at_utc=now,
        meter_serial=meter_serial,
        correlation_id=corr_id,
    ).unwrap()
    wo = WorkOrder.create(
        external_work_order_id=f"SAP-WO-{tag}",
        service_point_id=sp_id,
        work_type="METER_INSPECTION",
        status=WorkOrderStatus.OPEN,
        priority=WorkOrderPriority.URGENT,
        created_at_utc=now,
        meter_serial=meter_serial,
        correlation_id=corr_id,
    ).unwrap()

    try:
        async with db_provider.session() as seed_session:
            assert (await SqlAlchemyMeterAssetRepository(seed_session).upsert_scd2(meter)).is_ok
            assert (await SqlAlchemyBatchManifestRepository(seed_session).save(batch)).is_ok
            ext_repo = SqlAlchemyExtractionJobRepository(seed_session)
            assert (await ext_repo.save_job(job)).is_ok
            assert (await ext_repo.save_slices((slc,))).is_ok
            assert (
                await SqlAlchemyDeliveryLedgerRepository(seed_session).claim_in_flight(
                    dlv, now_utc=now
                )
            ).is_ok
            assert (
                await SqlAlchemyDeliveryLedgerRepository(seed_session).claim_in_flight(
                    oms_dlv, now_utc=now
                )
            ).is_ok
            assert (
                await SqlAlchemyDeliveryLedgerRepository(seed_session).claim_in_flight(
                    unmapped_cluster_dlv, now_utc=now
                )
            ).is_ok
            assert (
                await SqlAlchemyMeterEventRepository(seed_session).bulk_upsert(
                    [meter_event, meter_event_peer, unmapped_event]
                )
            ).is_ok
            assert (await SqlAlchemyServiceOrderRepository(seed_session).upsert(so)).is_ok
            assert (await SqlAlchemyWorkOrderRepository(seed_session).upsert(wo)).is_ok
            await seed_session.commit()

        assert await store.ping() is True

        metrics = await store.get_24h_health_metrics(since_utc=now - timedelta(hours=24))
        assert metrics.raw_rows_24h >= 10

        batches_page = await store.list_batches(correlation_id=corr_id)
        assert batches_page.total_count == 1
        assert await store.get_batch_by_id(batch.id) is not None

        jobs_page = await store.list_extraction_jobs(requested_by_system="oracle_mdm")
        assert jobs_page.total_count >= 1
        assert await store.get_extraction_job_by_id(job.id) is not None
        job_with_slices = await store.get_extraction_job_with_slices(job.id)
        assert job_with_slices is not None
        assert len(job_with_slices[1]) == 1
        assert await store.get_extraction_job_with_slices("ig_job_missing_none") is None
        assert await store.get_extraction_slice_by_id(slc.id) is not None

        dlv_page = await store.list_deliveries(correlation_id=corr_id)
        assert dlv_page.total_count == 1
        assert await store.get_delivery_by_id(dlv.id) is not None

        event_page = await store.list_meter_events(meter_serial=meter_serial)
        assert event_page.total_count == 1

        audit_entry = OperatorAuditEntry.create(
            actor_subject=f"ops-pg-{tag}",
            action=PlatformAuditAction.DELIVERY_REPLAY.value,
            resource_type="delivery_ledger",
            resource_id=dlv.id,
            reason=f"PG adapter audit verification {tag}",
        )
        assert (await store.append_audit_log(audit_entry)).is_ok
        audit_page = await store.list_audit_log(resource_id=dlv.id, limit=5)
        assert audit_page.total_count == 1
        assert audit_page.items[0].id == audit_entry.id

        meters_page = await store.list_meter_assets(query=meter_serial)
        assert meters_page.total_count == 1
        so_page = await store.list_service_orders(query=so.external_order_id)
        assert so_page.total_count == 1
        wo_page = await store.list_work_orders(query=wo.external_work_order_id)
        assert wo_page.total_count == 1

        empty_lineage = await store.search_lineage_snapshot("   ")
        assert empty_lineage.meter_asset is None

        sp_lineage = await store.search_lineage_snapshot(sp_id)
        assert sp_lineage.meter_asset is not None
        assert sp_lineage.meter_asset.meter_serial == meter_serial
        assert sp_lineage.service_order is not None
        assert sp_lineage.work_order is not None
        assert len(sp_lineage.meter_events) == 1
        assert any(d.id == oms_dlv.id for d in sp_lineage.deliveries)

        # Reverse cross-link: searching by meter_event.id resolves meter_asset too
        ev_lineage = await store.search_lineage_snapshot(meter_event.id)
        assert ev_lineage.meter_asset is not None
        assert ev_lineage.meter_asset.meter_serial == meter_serial
        assert any(d.id == oms_dlv.id for d in ev_lineage.deliveries)

        # Multi-meter feeder search does NOT arbitrarily back-fill a single meter's asset/orders
        feeder_lineage = await store.search_lineage_snapshot(f"FDR-{tag}")
        assert len(feeder_lineage.meter_events) == 2
        assert feeder_lineage.meter_asset is None

        # Unmapped event cluster delivery resolves via JSONB GIN containment
        unmapped_lineage = await store.search_lineage_snapshot(unmapped_event.id)
        assert any(d.id == unmapped_cluster_dlv.id for d in unmapped_lineage.deliveries)

        batch_lineage = await store.search_lineage_snapshot(batch.id)
        assert batch_lineage.extraction_job is not None
        assert len(batch_lineage.deliveries) == 1

        meter_detail = await store.get_record_detail_snapshot(
            entity_type="meter_asset", record_id=meter_serial
        )
        assert meter_detail is not None
        assert meter_detail.meter_asset is not None
        so_detail = await store.get_record_detail_snapshot(
            entity_type="service_order", record_id=so.external_order_id
        )
        assert so_detail is not None
        assert so_detail.service_order is not None
        wo_detail = await store.get_record_detail_snapshot(
            entity_type="work_order", record_id=wo.external_work_order_id
        )
        assert wo_detail is not None
        assert wo_detail.work_order is not None
        event_detail = await store.get_record_detail_snapshot(
            entity_type="meter_events", record_id=meter_event.external_event_id
        )
        assert event_detail is not None
        assert event_detail.meter_event is not None
        assert event_detail.meter_event.id == meter_event.id
        assert any(d.id == oms_dlv.id for d in event_detail.deliveries)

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
                entity_type="unknown_type", record_id=meter_serial
            )
            is None
        )
    finally:
        async with db_provider.session() as cleanup:
            await cleanup.execute(
                text("DELETE FROM delivery_ledger WHERE id = :id"), {"id": dlv.id}
            )
            await cleanup.execute(
                text("DELETE FROM delivery_ledger WHERE id = :id"), {"id": oms_dlv.id}
            )
            await cleanup.execute(
                text("DELETE FROM delivery_ledger WHERE id = :id"),
                {"id": unmapped_cluster_dlv.id},
            )
            await cleanup.execute(
                text("DELETE FROM extraction_slices WHERE id = :id"), {"id": slc.id}
            )
            await cleanup.execute(
                text("DELETE FROM extraction_jobs WHERE id = :id"), {"id": job.id}
            )
            await cleanup.execute(
                text("DELETE FROM meter_events WHERE id IN (:id1, :id2, :id3)"),
                {
                    "id1": meter_event.id,
                    "id2": meter_event_peer.id,
                    "id3": unmapped_event.id,
                },
            )
            await cleanup.execute(text("DELETE FROM service_orders WHERE id = :id"), {"id": so.id})
            await cleanup.execute(text("DELETE FROM work_orders WHERE id = :id"), {"id": wo.id})
            await cleanup.execute(
                text("DELETE FROM batch_manifests WHERE id = :id"), {"id": batch.id}
            )
            await cleanup.execute(text("DELETE FROM meter_assets WHERE id = :id"), {"id": meter.id})
            await cleanup.commit()
