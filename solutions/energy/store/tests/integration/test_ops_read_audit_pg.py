"""Narrow PG16 SAVEPOINT integration tests for AuditLogRepository and OpsReadRepository."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from audit import (
    OperatorAuditEntry,
    PlatformAuditAction,
    SqlAlchemyAuditLogRepository,
)
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
    DeliveryTransport,
    SqlAlchemyDeliveryLedgerRepository,
)
from energy_canonical import (
    BatchManifest,
    BatchStatus,
    CommandResponseMode,
    CommandTransport,
    Consumer,
    ConsumerType,
    DeliveryMode,
    DeliverySourceRefType,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    EnergyAuditAction,
    ExtractionJob,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
    GridTopology,
    HesDispatchMode,
    InboundMeterEvent,
    MeterAsset,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
    MeterHesBinding,
    PhaseConfiguration,
    Premise,
    PremiseType,
    ServiceOrder,
    ServiceOrderType,
    ServicePoint,
    WorkOrder,
    WorkOrderPriority,
)
from energy_store import (
    SqlAlchemyBatchManifestRepository,
    SqlAlchemyConsumerRepository,
    SqlAlchemyDeviceCommandRepository,
    SqlAlchemyExtractionJobRepository,
    SqlAlchemyGridTopologyRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyMeterEventRepository,
    SqlAlchemyMeterHesBindingRepository,
    SqlAlchemyOpsReadRepository,
    SqlAlchemyPremiseRepository,
    SqlAlchemyServiceOrderRepository,
    SqlAlchemyServicePointRepository,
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
        action=PlatformAuditAction.DELIVERY_REPLAY.value,
        resource_type="delivery_ledger",
        resource_id="ig_dlv_1",
        reason="INC-100",
        metadata={"target_system": "oracle_mdm"},
        created_at_utc=now,
    )
    second = OperatorAuditEntry.create(
        actor_subject="usr_bob",
        action=EnergyAuditAction.QUARANTINE_REPROCESS.value,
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
        actor_subject="usr_alice", action=PlatformAuditAction.DELIVERY_REPLAY.value
    )
    assert len(filtered) == 1
    assert filtered[0].id == first.id
    assert (
        await repo.count_recent(
            actor_subject="usr_alice", action=PlatformAuditAction.DELIVERY_REPLAY.value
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
        action=PlatformAuditAction.DELIVERY_REPLAY.value,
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
    meter_event_repo = SqlAlchemyMeterEventRepository(db_session)
    read_repo = SqlAlchemyOpsReadRepository(db_session)

    before_metrics = await read_repo.get_24h_health_metrics(since_utc=now - timedelta(hours=24))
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

    metrics = await read_repo.get_24h_health_metrics(since_utc=now - timedelta(hours=24))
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
    dlv_repo = SqlAlchemyDeliveryLedgerRepository(db_session)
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
    assert len(await read_repo.find_meter_events_matching("SP-OPS-PG-99")) == 1
    assert await read_repo.find_meter_events_matching("") == ()


@pytest.mark.narrow_integration
async def test_orphan_quality_checks_lifecycle_pg(
    db_session: AsyncSession,
) -> None:
    consumer_repo = SqlAlchemyConsumerRepository(db_session)
    premise_repo = SqlAlchemyPremiseRepository(db_session)
    sp_repo = SqlAlchemyServicePointRepository(db_session)
    meter_repo = SqlAlchemyMeterAssetRepository(db_session)
    binding_repo = SqlAlchemyMeterHesBindingRepository(db_session)
    topo_repo = SqlAlchemyGridTopologyRepository(db_session)
    read_repo = SqlAlchemyOpsReadRepository(db_session)

    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    orphan_sp = "SP-ORPHAN-PG-1"
    orphan_serial = "MTR-ORPHAN-PG-1"

    assert (
        await meter_repo.upsert_scd2(
            MeterAsset.create(
                meter_serial=orphan_serial,
                iana_timezone="America/Chicago",
                effective_from_utc=now,
                service_point_code=orphan_sp,
            ).unwrap()
        )
    ).is_ok
    assert (
        await topo_repo.upsert(
            GridTopology.create(
                service_point_code=orphan_sp,
                substation_id="SUB-PG-1",
                feeder_id="FDR-PG-9",
                transformer_id="TX-PG-9",
                phase_configuration=PhaseConfiguration.ABC,
            ).unwrap()
        )
    ).is_ok

    checks_with_orphans = {c.check_key: c for c in await read_repo.get_orphan_quality_checks()}
    assert orphan_serial in checks_with_orphans["meter_assets_missing_service_point"].sample_keys
    assert orphan_serial in checks_with_orphans["meter_assets_missing_hes_binding"].sample_keys
    assert orphan_sp in checks_with_orphans["grid_topology_missing_service_point"].sample_keys

    # Link remaining CIM entities by business keys (no cross-entity FKs)
    assert (
        await consumer_repo.upsert(
            Consumer.create(
                account_number="ACC-PG-001",
                full_name="Ada Lovelace",
                consumer_type=ConsumerType.COMMERCIAL,
                email="ada@utility.example",
            ).unwrap()
        )
    ).is_ok
    assert (
        await premise_repo.upsert(
            Premise.create(
                premise_code="PRM-PG-001",
                street_address="100 Grid Way",
                city="Austin",
                postal_code="78701",
                premise_type=PremiseType.COMMERCIAL,
            ).unwrap()
        )
    ).is_ok
    assert (
        await sp_repo.upsert(
            ServicePoint.create(
                service_point_code=orphan_sp,
                premise_code="PRM-PG-001",
                account_number="ACC-PG-001",
                service_class="COM-TOU",
            ).unwrap()
        )
    ).is_ok
    assert (
        await binding_repo.upsert(
            MeterHesBinding.create(
                meter_serial=orphan_serial,
                hes_vendor="landis_gyr",
                hes_endpoint_key="lg-pg-01",
                hes_device_id="DEV-ORPHAN-PG-1",
            ).unwrap()
        )
    ).is_ok

    assert await read_repo.count_consumers(query="ACC-PG-001") == 1
    assert await read_repo.count_premises(query="PRM-PG-001") == 1
    assert await read_repo.count_service_points(query=orphan_sp) == 1
    assert await read_repo.count_meter_hes_bindings(query=orphan_serial) == 1
    assert await read_repo.count_grid_topology(query=orphan_sp) == 1

    checks_resolved = {c.check_key: c for c in await read_repo.get_orphan_quality_checks()}
    assert orphan_serial not in checks_resolved["meter_assets_missing_service_point"].sample_keys
    assert orphan_serial not in checks_resolved["meter_assets_missing_hes_binding"].sample_keys
    assert orphan_sp not in checks_resolved["grid_topology_missing_service_point"].sample_keys
    assert checks_resolved["service_points_missing_premise"].orphan_count == 0
    assert checks_resolved["service_points_missing_consumer"].orphan_count == 0


@pytest.mark.narrow_integration
async def test_ops_read_repository_queries_device_commands_batches_deliveries_pg(
    db_session: AsyncSession,
) -> None:
    now = datetime(2026, 6, 1, 14, 0, tzinfo=UTC)
    cmd_repo = SqlAlchemyDeviceCommandRepository(db_session)
    dlv_repo = SqlAlchemyDeliveryLedgerRepository(db_session)
    read_repo = SqlAlchemyOpsReadRepository(db_session)

    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-OPS-PG-01",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=3),
        total_count=1,
        temporal_workflow_id="wf-ops-read-pg-01",
        now_utc=now,
    ).unwrap()
    assert (await cmd_repo.save_batch(batch)).is_ok

    dlv = DeliveryLedgerEntry.in_flight(
        idempotency_key="hes_cmd:landis_gyr:ops_pg_01",
        target_system="landis_gyr",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.DEVICE_COMMAND_BATCH,
        source_ref_id=batch.id,
        record_count=1,
        payload_sha256=hashlib.sha256(b"cmd-pg").hexdigest(),
        request_payload_json={"meter_serial": "MTR-OPS-PG-01"},
        correlation_id="corr-ops-cmd-pg",
        created_at_utc=now,
    ).unwrap()
    assert (await dlv_repo.claim_in_flight(dlv, now_utc=now)).is_ok

    cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-OPS-PG-01",
            meter_serial="MTR-OPS-PG-01",
            service_point_code="SP-OPS-PG-01",
            account_number="ACC-OPS-PG-01",
            expires_at_utc=now + timedelta(hours=3),
        )
        .unwrap()
        .mark_terminal(
            status=DeviceCommandStatus.SUCCEEDED,
            reason_code=DisconnectReasonCode.HES_DISCONNECTED,
            detail="Relay opened",
            completed_at_utc=now + timedelta(seconds=10),
            dispatched_at_utc=now + timedelta(seconds=2),
            hes_vendor="landis_gyr",
            hes_transport=CommandTransport.REST,
            hes_dispatch_mode=HesDispatchMode.SYNC_TERMINAL,
            hes_delivery_ledger_id=dlv.id,
        )
        .unwrap()
    )
    assert (await cmd_repo.save_commands([cmd])).is_ok

    counts = await read_repo.get_entity_catalog_counts()
    assert counts["device_commands"] >= 1

    listed = await read_repo.list_device_commands(
        query="MTR-OPS-PG-01",
        status="SUCCEEDED",
        batch_id=batch.id,
    )
    assert len(listed) == 1
    assert listed[0].id == cmd.id
    assert (
        await read_repo.count_device_commands(
            query="MTR-OPS-PG-01",
            status="SUCCEEDED",
            batch_id=batch.id,
        )
        == 1
    )

    by_id = await read_repo.get_device_command_by_id_or_external(cmd.id)
    assert by_id is not None
    by_ext = await read_repo.get_device_command_by_id_or_external("EXT-OPS-PG-01")
    assert by_ext is not None and by_ext.id == cmd.id

    batches = await read_repo.list_device_command_batches(status="RECEIVED")
    assert any(b.id == batch.id for b in batches)
    assert await read_repo.count_device_command_batches(status="RECEIVED") >= 1
    fetched_batch = await read_repo.get_device_command_batch_by_id(batch.id)
    assert fetched_batch is not None
    by_wf = await read_repo.get_device_command_batch_by_workflow_id("wf-ops-read-pg-01")
    assert by_wf is not None and by_wf.id == batch.id

    deliveries = await read_repo.get_deliveries_by_ids([dlv.id])
    assert len(deliveries) == 1
    assert deliveries[0].id == dlv.id
    assert await read_repo.get_deliveries_by_ids([]) == ()


@pytest.mark.narrow_integration
async def test_find_meter_event_cluster_deliveries_matches_by_event_ids_pg(
    db_session: AsyncSession,
) -> None:
    now = datetime(2026, 6, 2, 12, 0, tzinfo=UTC)
    read_repo = SqlAlchemyOpsReadRepository(db_session)
    dlv_repo = SqlAlchemyDeliveryLedgerRepository(db_session)

    matching_entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-cluster-pg-match",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER,
        source_ref_id="cluster:unmapped:2:abcd1234",
        correlation_id="corr-cluster-pg-1",
        payload_sha256="c" * 64,
        request_payload_json={
            "outages": [
                {"outageId": "ig_mev_cluster_target", "externalOutageId": "ext-cluster-target"},
                {"outageId": "ig_mev_cluster_peer", "externalOutageId": "ext-cluster-peer"},
            ]
        },
        record_count=2,
        created_at_utc=now,
    ).unwrap()
    unrelated_entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-cluster-pg-other",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER,
        source_ref_id="cluster:unmapped:1:ffff9999",
        correlation_id="corr-cluster-pg-2",
        payload_sha256="d" * 64,
        request_payload_json={"other": True},
        record_count=1,
        created_at_utc=now,
    ).unwrap()
    claimed_match = (await dlv_repo.claim_in_flight(matching_entry, now_utc=now)).unwrap().entry
    (await dlv_repo.claim_in_flight(unrelated_entry, now_utc=now)).unwrap()

    by_id = await read_repo.find_meter_event_cluster_deliveries(
        event_id="ig_mev_cluster_target",
        external_event_id="",
    )
    assert [d.id for d in by_id] == [claimed_match.id]

    by_ext = await read_repo.find_meter_event_cluster_deliveries(
        event_id="",
        external_event_id="ext-cluster-target",
    )
    assert [d.id for d in by_ext] == [claimed_match.id]

    no_match = await read_repo.find_meter_event_cluster_deliveries(
        event_id="ig_mev_nonexistent",
        external_event_id="ext-nonexistent",
    )
    assert no_match == ()
