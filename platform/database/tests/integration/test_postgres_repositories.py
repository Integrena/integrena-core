"""Narrow integration tests against real PostgreSQL 16 inside nested SAVEPOINT rollbacks."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from integrena_canonical import (
    BatchManifest,
    DeliveryClaimOutcome,
    DeliveryLedgerEntry,
    DeliverySourceRefType,
    DeliveryStatus,
    DeliveryTransport,
    GemEntityType,
    GlobalEntityMapEntry,
    HesVendor,
    MeterAsset,
    RawEventAudit,
    RawEventStatus,
    ServiceOrder,
    ServiceOrderStatus,
    ServiceOrderType,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderStatus,
)
from integrena_database import (
    DatabaseProvider,
    SqlAlchemyBatchManifestRepository,
    SqlAlchemyDeliveryLedgerRepository,
    SqlAlchemyGlobalEntityMapRepository,
    SqlAlchemyMeterAssetRepository,
    SqlAlchemyRawEventAuditRepository,
    SqlAlchemyServiceOrderRepository,
    SqlAlchemyWorkOrderRepository,
)


@pytest_asyncio.fixture
async def db_session() -> AsyncIterator[AsyncSession]:
    """Yield an AsyncSession wrapped in a rolled-back outer transaction + SAVEPOINT."""
    url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
    provider = DatabaseProvider.from_url(url)
    try:
        async with provider.engine.connect() as connection:
            outer_tx = await connection.begin()
            session = AsyncSession(
                bind=connection,
                expire_on_commit=False,
                join_transaction_mode="create_savepoint",
            )
            try:
                yield session
            finally:
                await session.close()
                await outer_tx.rollback()
    finally:
        await provider.close()


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_meter_asset_repository_scd2_swap_preserves_historical_window(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyMeterAssetRepository(db_session)
    v1 = MeterAsset.create(
        meter_serial="MTR-SWAP-001",
        hes_vendor=HesVendor.ZONOS.value,
        hes_endpoint_key="zonos_west",
        hes_device_id="DEV-V1",
        iana_timezone="America/Chicago",
        effective_from_utc=datetime(2026, 10, 1, 0, 0, tzinfo=UTC),
        service_point_id="SP-100",
        multiplier=Decimal("1.000000"),
    ).unwrap()
    assert (await repo.upsert_scd2(v1)).is_ok

    v2 = MeterAsset.create(
        meter_serial="MTR-SWAP-001",
        hes_vendor=HesVendor.ZONOS.value,
        hes_endpoint_key="zonos_west",
        hes_device_id="DEV-V2",
        iana_timezone="America/Chicago",
        effective_from_utc=datetime(2026, 10, 15, 0, 0, tzinfo=UTC),
        service_point_id="SP-100",
        multiplier=Decimal("2.000000"),
    ).unwrap()
    assert (await repo.upsert_scd2(v2)).is_ok

    current = await repo.get_current_by_serial("MTR-SWAP-001")
    assert current is not None
    assert current.hes_device_id == "DEV-V2"
    assert current.multiplier == Decimal("2.000000")

    oct_14 = await repo.get_effective_at("MTR-SWAP-001", datetime(2026, 10, 14, 12, 0, tzinfo=UTC))
    assert oct_14 is not None
    assert oct_14.hes_device_id == "DEV-V1"
    assert oct_14.is_current is False

    oct_15 = await repo.get_effective_at("MTR-SWAP-001", datetime(2026, 10, 15, 0, 0, tzinfo=UTC))
    assert oct_15 is not None
    assert oct_15.hes_device_id == "DEV-V2"

    by_hes = await repo.list_current_by_hes(HesVendor.ZONOS.value, "zonos_west")
    assert any(item.meter_serial == "MTR-SWAP-001" for item in by_hes)

    out_of_order = MeterAsset.create(
        meter_serial="MTR-SWAP-001",
        hes_vendor=HesVendor.ZONOS.value,
        hes_endpoint_key="zonos_west",
        hes_device_id="DEV-STALE",
        iana_timezone="America/Chicago",
        effective_from_utc=datetime(2026, 10, 10, 0, 0, tzinfo=UTC),
    ).unwrap()
    stale_res = await repo.upsert_scd2(out_of_order)
    assert stale_res.is_err
    assert stale_res.unwrap_err().code == "INVALID_SCD2_TRANSITION"


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_batch_manifest_repository_enforces_zero_loss_constraint(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyBatchManifestRepository(db_session)
    received = BatchManifest.received(
        hes_vendor=HesVendor.LANDIS_GYR.value,
        hes_endpoint_key="lg_north",
        bronze_uri="s3://integrena-data/bronze/lg/batch.csv",
        bronze_sha256="c" * 64,
        bronze_bytes=2048,
        raw_row_count=100,
        received_at_utc=datetime(2026, 10, 31, 0, 0, tzinfo=UTC),
    ).unwrap()
    assert (await repo.save(received)).is_ok

    by_sha = await repo.get_by_bronze_sha256("c" * 64)
    assert by_sha is not None
    assert by_sha.id == received.id

    normalized = received.mark_normalized(
        silver_uri="s3://integrena-data/silver/lg/batch.parquet",
        quarantine_uri=None,
        valid_row_count=95,
        quarantined_row_count=3,
        duplicate_row_count=2,
        normalized_at_utc=datetime(2026, 10, 31, 0, 5, tzinfo=UTC),
    ).unwrap()
    assert (await repo.save(normalized)).is_ok

    overwrite_res = await repo.save(normalized)
    assert overwrite_res.is_err
    assert overwrite_res.unwrap_err().code == "ILLEGAL_BATCH_TRANSITION"

    loaded = await repo.get_by_id(received.id)
    assert loaded is not None
    assert loaded.valid_row_count == 95

    with pytest.raises(IntegrityError):
        async with db_session.begin_nested():
            await db_session.execute(
                text("UPDATE batch_manifests SET valid_row_count = 10 WHERE id = :batch_id"),
                {"batch_id": received.id},
            )


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_raw_event_audit_repository_enforces_dedup_state_machine_invariants(
    db_session: AsyncSession,
) -> None:
    now = datetime(2026, 11, 1, 10, 0, tzinfo=UTC)
    repo = SqlAlchemyRawEventAuditRepository(db_session)

    # Identical payload_sha256 WITHOUT external_dedup_key can be audited twice (retries/re-sends)
    raw1 = RawEventAudit.received(
        source_system="sap_isu",
        event_type="service_order.created",
        payload_sha256="f" * 64,
        payload_bytes=256,
        received_at_utc=now,
        request_payload_json={"order": "SO-PG-1"},
    ).unwrap()
    raw2 = RawEventAudit.received(
        source_system="sap_isu",
        event_type="service_order.created",
        payload_sha256="f" * 64,
        payload_bytes=256,
        received_at_utc=now + timedelta(seconds=5),
        request_payload_json={"order": "SO-PG-1"},
    ).unwrap()
    saved1 = (await repo.save(raw1)).unwrap()
    saved2 = (await repo.save(raw2)).unwrap()
    assert saved1.id != saved2.id
    latest = await repo.get_by_sha256("f" * 64)
    assert latest is not None
    assert latest.id == saved2.id

    # Optional external_dedup_key enforces partial uniqueness
    dedup1 = RawEventAudit.received(
        source_system="sap_isu",
        event_type="service_order.created",
        external_dedup_key="ext-dedup-1",
        payload_sha256="1" * 64,
        payload_bytes=64,
        received_at_utc=now,
        request_payload_json={"k": 1},
    ).unwrap()
    dedup2 = RawEventAudit.received(
        source_system="sap_isu",
        event_type="service_order.created",
        external_dedup_key="ext-dedup-1",
        payload_sha256="1" * 64,
        payload_bytes=64,
        received_at_utc=now,
        request_payload_json={"k": 1},
    ).unwrap()
    assert (await repo.save(dedup1)).is_ok
    assert (await repo.save(dedup2)).unwrap_err().code == "DUPLICATE_RAW_EVENT"
    found_dedup = await repo.get_by_dedup_key(
        source_system="sap_isu",
        event_type="service_order.created",
        external_dedup_key="ext-dedup-1",
    )
    assert found_dedup is not None
    assert found_dedup.id == dedup1.id

    # Mutating payload_sha256 or regressing NORMALIZED is rejected
    norm = saved1.mark_normalized(processed_at_utc=now + timedelta(seconds=10)).unwrap()
    assert (await repo.save(norm)).is_ok
    tampered = replace(norm, payload_sha256="2" * 64)
    assert (await repo.save(tampered)).unwrap_err().code == "RAW_EVENT_PAYLOAD_IMMUTABLE"
    regressed = replace(norm, status=RawEventStatus.QUARANTINED)
    assert (await repo.save(regressed)).unwrap_err().code == "INVALID_RAW_EVENT_TRANSITION"


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_gem_repository_enforces_immutability_reassignment_conflicts(
    db_session: AsyncSession,
) -> None:
    now = datetime(2026, 11, 1, 10, 0, tzinfo=UTC)
    gem_repo = SqlAlchemyGlobalEntityMapRepository(db_session)

    gem = GlobalEntityMapEntry.create(
        entity_type=GemEntityType.SERVICE_ORDER,
        canonical_id="ig_sro_pg_1",
        external_system="sap_isu",
        external_id="SAP-SO-PG-1",
        now_utc=now,
        last_synced_hash="e" * 64,
        last_synced_at_utc=now,
    ).unwrap()
    assert (await gem_repo.upsert(gem)).is_ok

    resolved = await gem_repo.resolve_canonical_id(
        entity_type=GemEntityType.SERVICE_ORDER,
        external_system="sap_isu",
        external_id="SAP-SO-PG-1",
    )
    assert resolved is not None
    assert resolved.canonical_id == "ig_sro_pg_1"

    # Same canonical_id + external_id updates hash cleanly
    synced = gem.with_sync_state(
        synced_hash="d" * 64, synced_at_utc=now + timedelta(minutes=1)
    ).unwrap()
    assert (await gem_repo.upsert(synced)).unwrap().last_synced_hash == "d" * 64

    # Silent external_id overwrite on upsert is REFUSED
    silent_change = GlobalEntityMapEntry.create(
        entity_type=GemEntityType.SERVICE_ORDER,
        canonical_id="ig_sro_pg_1",
        external_system="sap_isu",
        external_id="SAP-SO-DIFFERENT",
        now_utc=now + timedelta(minutes=2),
    ).unwrap()
    assert (await gem_repo.upsert(silent_change)).unwrap_err().code == "GEM_EXTERNAL_ID_IMMUTABLE"

    # Another canonical entity claiming same external_id returns GEM_CONFLICT
    conflict = GlobalEntityMapEntry.create(
        entity_type=GemEntityType.SERVICE_ORDER,
        canonical_id="ig_sro_pg_2",
        external_system="sap_isu",
        external_id="SAP-SO-PG-1",
        now_utc=now + timedelta(minutes=2),
    ).unwrap()
    assert (await gem_repo.upsert(conflict)).unwrap_err().code == "GEM_CONFLICT"

    # Explicit audited reassignment succeeds and clears stale last_synced_hash (M2)
    reassigned = (
        await gem_repo.reassign_external_id(
            entity_type=GemEntityType.SERVICE_ORDER,
            canonical_id="ig_sro_pg_1",
            external_system="sap_isu",
            new_external_id="SAP-SO-PG-NEW",
            updated_at_utc=now + timedelta(minutes=3),
        )
    ).unwrap()
    assert reassigned.external_id == "SAP-SO-PG-NEW"
    assert reassigned.last_synced_hash is None

    # Stale timestamp update rejected (M4)
    stale_gem = GlobalEntityMapEntry.create(
        entity_type=GemEntityType.SERVICE_ORDER,
        canonical_id="ig_sro_pg_1",
        external_system="sap_isu",
        external_id="SAP-SO-PG-NEW",
        now_utc=now,
    ).unwrap()
    assert (await gem_repo.upsert(stale_gem)).unwrap_err().code == "STALE_GEM_UPDATE"

    # Reassignment on missing canonical returns GEM_NOT_FOUND
    assert (
        await gem_repo.reassign_external_id(
            entity_type=GemEntityType.SERVICE_ORDER,
            canonical_id="ig_sro_missing",
            external_system="sap_isu",
            new_external_id="SAP-X",
            updated_at_utc=now + timedelta(minutes=4),
        )
    ).unwrap_err().code == "GEM_NOT_FOUND"

    # Second canonical entity creates conflict on reassignment
    other_gem = GlobalEntityMapEntry.create(
        entity_type=GemEntityType.SERVICE_ORDER,
        canonical_id="ig_sro_pg_other",
        external_system="sap_isu",
        external_id="SAP-SO-OTHER",
        now_utc=now + timedelta(minutes=4),
    ).unwrap()
    assert (await gem_repo.upsert(other_gem)).is_ok
    assert (
        await gem_repo.reassign_external_id(
            entity_type=GemEntityType.SERVICE_ORDER,
            canonical_id="ig_sro_pg_other",
            external_system="sap_isu",
            new_external_id="SAP-SO-PG-NEW",
            updated_at_utc=now + timedelta(minutes=5),
        )
    ).unwrap_err().code == "GEM_CONFLICT"

    resolved_ext = await gem_repo.resolve_external_id(
        entity_type=GemEntityType.SERVICE_ORDER,
        canonical_id="ig_sro_pg_1",
        external_system="sap_isu",
    )
    assert resolved_ext is not None
    assert resolved_ext.external_id == "SAP-SO-PG-NEW"
    listed_gems = await gem_repo.list_for_canonical(
        entity_type=GemEntityType.SERVICE_ORDER, canonical_id="ig_sro_pg_1"
    )
    assert len(listed_gems) == 1


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_service_order_work_order_repositories_enforce_fk_terminal_guards(
    db_session: AsyncSession,
) -> None:
    now = datetime(2026, 11, 1, 10, 0, tzinfo=UTC)
    raw_repo = SqlAlchemyRawEventAuditRepository(db_session)
    so_repo = SqlAlchemyServiceOrderRepository(db_session)
    wo_repo = SqlAlchemyWorkOrderRepository(db_session)

    raw = RawEventAudit.received(
        source_system="cis",
        event_type="order.created",
        payload_sha256="9" * 64,
        payload_bytes=128,
        received_at_utc=now,
        request_payload_json={"order": "SO-PG-1"},
    ).unwrap()
    saved_raw = (await raw_repo.save(raw)).unwrap()

    # Bad source_event_id FK returns structured Result.fail instead of crashing!
    bad_so = ServiceOrder.create(
        external_order_id="SO-BAD-FK",
        service_point_id="SP-1",
        order_type=ServiceOrderType.MOVE_IN,
        requested_at_utc=now,
        source_event_id="ig_raw_does_not_exist",
    ).unwrap()
    assert (await so_repo.upsert(bad_so)).unwrap_err().code == "INVALID_SOURCE_EVENT_REFERENCE"

    so = ServiceOrder.create(
        external_order_id="SO-PG-1",
        service_point_id="SP-PG-1",
        order_type=ServiceOrderType.MOVE_IN,
        requested_at_utc=now,
        source_event_id=saved_raw.id,
    ).unwrap()
    saved_so = (await so_repo.upsert(so)).unwrap()
    completed_so = saved_so.mark_completed(completed_at_utc=now + timedelta(minutes=5)).unwrap()
    assert (await so_repo.upsert(completed_so)).unwrap().status is ServiceOrderStatus.COMPLETED

    # Stale webhook cannot regress COMPLETED -> RECEIVED
    stale_so = ServiceOrder.create(
        external_order_id="SO-PG-1",
        service_point_id="SP-PG-1",
        order_type=ServiceOrderType.MOVE_IN,
        requested_at_utc=now,
        updated_at_utc=now + timedelta(minutes=6),
        status=ServiceOrderStatus.RECEIVED,
    ).unwrap()
    assert (await so_repo.upsert(stale_so)).unwrap_err().code == "INVALID_SERVICE_ORDER_TRANSITION"
    assert (await so_repo.get_by_id(saved_so.id)) is not None
    assert (await so_repo.get_by_external_id("SO-PG-1")) is not None

    # Older updated_at_utc rejected with STALE_ORDER_UPDATE
    older_so = replace(completed_so, updated_at_utc=now)
    assert (await so_repo.upsert(older_so)).unwrap_err().code == "STALE_ORDER_UPDATE"

    # Bad WorkOrder FK rejected cleanly
    bad_wo = WorkOrder.create(
        external_work_order_id="WO-BAD-FK",
        service_point_id="SP-PG-1",
        work_type="METER_VERIFY",
        created_at_utc=now,
        source_event_id="ig_raw_does_not_exist",
    ).unwrap()
    assert (await wo_repo.upsert(bad_wo)).unwrap_err().code == "INVALID_SOURCE_EVENT_REFERENCE"

    wo = WorkOrder.create(
        external_work_order_id="WO-PG-1",
        service_point_id="SP-PG-1",
        work_type="METER_VERIFY",
        priority=WorkOrderPriority.URGENT,
        created_at_utc=now,
        source_event_id=saved_raw.id,
    ).unwrap()
    saved_wo = (await wo_repo.upsert(wo)).unwrap()
    done_wo = saved_wo.mark_completed(completed_at_utc=now + timedelta(minutes=10)).unwrap()
    assert (await wo_repo.upsert(done_wo)).unwrap().status is WorkOrderStatus.COMPLETED
    assert (await wo_repo.get_by_id(saved_wo.id)) is not None
    assert (await wo_repo.get_by_external_id("WO-PG-1")) is not None

    # WorkOrder stale timestamp and terminal regression blocked
    assert (
        await wo_repo.upsert(replace(done_wo, updated_at_utc=now))
    ).unwrap_err().code == "STALE_ORDER_UPDATE"
    reg_wo = WorkOrder.create(
        external_work_order_id="WO-PG-1",
        service_point_id="SP-PG-1",
        work_type="METER_VERIFY",
        created_at_utc=now,
        updated_at_utc=now + timedelta(minutes=11),
        status=WorkOrderStatus.OPEN,
    ).unwrap()
    assert (await wo_repo.upsert(reg_wo)).unwrap_err().code == "INVALID_WORK_ORDER_TRANSITION"

    # DB CHECK constraint enforces priority 1..5 directly in PostgreSQL
    with pytest.raises(IntegrityError):
        async with db_session.begin_nested():
            await db_session.execute(
                text("UPDATE work_orders SET priority = 99 WHERE id = :wo_id"),
                {"wo_id": saved_wo.id},
            )


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_delivery_ledger_repository_enforces_claims_leases_reclaims_immutability(
    db_session: AsyncSession,
) -> None:
    now = datetime(2026, 11, 1, 10, 0, tzinfo=UTC)
    dlv_repo = SqlAlchemyDeliveryLedgerRepository(db_session)

    dlv = DeliveryLedgerEntry.in_flight(
        idempotency_key="sap:so:pg:1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="ig_sro_pg_1",
        payload_sha256="e" * 64,
        record_count=1,
        created_at_utc=now,
        lease_seconds=60,
        request_payload_json={"OrderId": "SO-PG-1"},
    ).unwrap()

    claim1 = (await dlv_repo.claim_in_flight(dlv, now_utc=now)).unwrap()
    assert claim1.outcome is DeliveryClaimOutcome.CLAIMED_NEW
    assert claim1.is_claimed_for_execution is True

    # Active IN_FLIGHT -> ALREADY_IN_FLIGHT
    claim2 = (await dlv_repo.claim_in_flight(dlv, now_utc=now + timedelta(seconds=10))).unwrap()
    assert claim2.outcome is DeliveryClaimOutcome.ALREADY_IN_FLIGHT
    assert claim2.is_claimed_for_execution is False

    # Expired IN_FLIGHT -> STALE_IN_FLIGHT_REQUIRES_RECONCILIATION
    claim_stale = (
        await dlv_repo.claim_in_flight(dlv, now_utc=now + timedelta(seconds=120))
    ).unwrap()
    assert claim_stale.outcome is DeliveryClaimOutcome.STALE_IN_FLIGHT_REQUIRES_RECONCILIATION

    # Payload hash mismatch on same idempotency_key -> IDEMPOTENCY_KEY_PAYLOAD_MISMATCH
    mismatch = DeliveryLedgerEntry.in_flight(
        idempotency_key="sap:so:pg:1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="ig_sro_pg_1",
        payload_sha256="a" * 64,
        record_count=1,
        created_at_utc=now,
        request_payload_json={"OrderId": "CHANGED"},
    ).unwrap()
    assert (
        await dlv_repo.claim_in_flight(mismatch, now_utc=now)
    ).unwrap_err().code == "IDEMPOTENCY_KEY_PAYLOAD_MISMATCH"

    # Mark RETRYING with HTTP 503 + body -> reclaim clears stale error fields and increments attempt_count
    retrying = claim1.entry.mark_retrying(
        error_code="SAP_ISU_HTTP_ERROR",
        error_detail="503",
        updated_at_utc=now + timedelta(seconds=5),
        http_status_code=503,
        response_payload_json={"error": "busy"},
    ).unwrap()
    assert (await dlv_repo.update_final(retrying)).unwrap().status is DeliveryStatus.RETRYING

    reclaimed = (await dlv_repo.claim_in_flight(dlv, now_utc=now + timedelta(seconds=15))).unwrap()
    assert reclaimed.outcome is DeliveryClaimOutcome.RECLAIMED_AFTER_FAILURE
    assert reclaimed.entry.attempt_count == 2
    assert reclaimed.entry.http_status_code is None
    assert reclaimed.entry.response_payload_json is None

    # Stale worker from attempt 1 fenced on update_final (C4)
    stale_attempt_done = claim1.entry.mark_delivered(
        delivered_at_utc=now + timedelta(seconds=18), external_ack_id="STALE-ACK"
    ).unwrap()
    assert (
        await dlv_repo.update_final(stale_attempt_done)
    ).unwrap_err().code == "STALE_DELIVERY_ATTEMPT"

    # Invalid claim states & naive timestamps rejected (C3)
    assert (
        await dlv_repo.claim_in_flight(dlv, now_utc=datetime(2026, 11, 1, 10, 0))
    ).unwrap_err().code == "NAIVE_TIMESTAMP"
    assert (
        await dlv_repo.claim_in_flight(retrying, now_utc=now)
    ).unwrap_err().code == "INVALID_CLAIM_STATE"

    # Mark DELIVERED -> subsequent claim returns ALREADY_DELIVERED and update_final refuses overwrite (B8)
    done = reclaimed.entry.mark_delivered(
        delivered_at_utc=now + timedelta(seconds=20),
        external_ack_id="SAP-ACK-PG-1",
        http_status_code=201,
        response_payload_json={"ack": "SAP-ACK-PG-1"},
    ).unwrap()
    finalized = (await dlv_repo.update_final(done)).unwrap()
    assert finalized.status is DeliveryStatus.DELIVERED
    assert finalized.response_payload_json == {"ack": "SAP-ACK-PG-1"}
    assert (await dlv_repo.update_final(done)).unwrap_err().code == "DELIVERY_ALREADY_FINALIZED"

    replay_claim = (
        await dlv_repo.claim_in_flight(dlv, now_utc=now + timedelta(seconds=25))
    ).unwrap()
    assert replay_claim.outcome is DeliveryClaimOutcome.ALREADY_DELIVERED

    listed = await dlv_repo.list_by_source_ref(
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="ig_sro_pg_1",
    )
    assert len(listed) == 1
