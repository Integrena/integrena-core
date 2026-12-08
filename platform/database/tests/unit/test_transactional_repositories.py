"""Pure zero-mock unit tests for transactional SQLAlchemy mappers, guards, and SQL builders.

All live PostgreSQL execution (locking, ON CONFLICT races, FK violations, CHECK constraints)
is tested against real PostgreSQL 16 in ``tests/integration/test_postgres_repositories.py``.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import CheckConstraint

from integrena_canonical import (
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
    Base,
    delivery_ledger_to_domain,
    delivery_ledger_to_record,
    gem_entry_to_domain,
    gem_entry_to_record,
    raw_event_audit_to_domain,
    raw_event_audit_to_record,
    service_order_to_domain,
    service_order_to_record,
    work_order_to_domain,
    work_order_to_record,
)
from integrena_database.repositories.meter_asset_repository import (
    build_current_meter_stmt,
    build_effective_at_meter_stmt,
    build_list_current_meters_stmt,
    build_lock_current_meter_stmt,
    close_scd2_record,
    meter_asset_to_record,
    validate_scd2_transition,
)
from integrena_database.repositories.transactional_repositories import (
    apply_delivery_final_update,
    apply_delivery_reclaim_update,
    apply_gem_reassignment,
    apply_gem_sync_update,
    apply_raw_event_update,
    apply_service_order_update,
    apply_work_order_update,
    build_delivery_by_key_stmt,
    build_delivery_by_source_ref_stmt,
    build_delivery_insert_stmt,
    build_gem_by_canonical_stmt,
    build_gem_by_external_stmt,
    build_gem_insert_stmt,
    build_gem_list_stmt,
    build_lock_delivery_by_id_stmt,
    build_lock_delivery_by_key_stmt,
    build_lock_gem_stmt,
    build_lock_raw_event_stmt,
    build_lock_service_order_stmt,
    build_lock_work_order_stmt,
    build_raw_event_by_dedup_stmt,
    build_raw_event_by_sha_stmt,
    build_service_order_by_external_stmt,
    build_service_order_insert_stmt,
    build_work_order_by_external_stmt,
    build_work_order_insert_stmt,
    delivery_not_found_error,
    duplicate_raw_event_error,
    entity_conflict_error,
    evaluate_existing_delivery_claim,
    gem_conflict_error,
    gem_not_found_error,
    invalid_source_event_error,
    upsert_race_error,
    validate_delivery_claim_input,
    validate_delivery_final_input,
    validate_delivery_final_update,
    validate_gem_upsert,
    validate_raw_event_update,
    validate_service_order_upsert,
    validate_work_order_upsert,
)


def _utc(hour: int = 0) -> datetime:
    return datetime(2026, 11, 1, hour, 0, tzinfo=UTC)


@pytest.mark.unit
def test_transactional_mappers_roundtrip_all_entities() -> None:
    raw = RawEventAudit.received(
        source_system="sap_isu",
        event_type="meter.swapped",
        payload_sha256="a" * 64,
        payload_bytes=200,
        received_at_utc=_utc(1),
        external_dedup_key="sap-evt-1",
        request_payload_json={"meter": "M1"},
        response_payload_json={"ok": True},
    ).unwrap()
    assert raw_event_audit_to_domain(raw_event_audit_to_record(raw)) == raw

    gem = GlobalEntityMapEntry.create(
        entity_type=GemEntityType.METER_ASSET,
        canonical_id="ig_mtr_1",
        external_system="sap_isu",
        external_id="SAP-EQ-1",
        now_utc=_utc(1),
        last_synced_hash="b" * 64,
        last_synced_at_utc=_utc(1),
    ).unwrap()
    assert gem_entry_to_domain(gem_entry_to_record(gem)) == gem

    so = ServiceOrder.create(
        external_order_id="SO-1",
        service_point_id="SP-1",
        order_type=ServiceOrderType.METER_SWAP,
        requested_at_utc=_utc(1),
        payload={"notes": "swap"},
    ).unwrap()
    assert service_order_to_domain(service_order_to_record(so)) == so

    wo = WorkOrder.create(
        external_work_order_id="WO-1",
        service_point_id="SP-1",
        work_type="REPAIR",
        created_at_utc=_utc(1),
        priority=WorkOrderPriority.URGENT,
        payload={"crew": "A"},
    ).unwrap()
    assert work_order_to_domain(work_order_to_record(wo)) == wo

    dlv = DeliveryLedgerEntry.in_flight(
        idempotency_key="sap:wo:1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.WORK_ORDER,
        source_ref_id=wo.id,
        payload_sha256="c" * 64,
        record_count=1,
        created_at_utc=_utc(1),
        lease_seconds=180,
        request_payload_json={"wo": "WO-1"},
    ).unwrap()
    assert delivery_ledger_to_domain(delivery_ledger_to_record(dlv)) == dlv


@pytest.mark.unit
def test_orm_schema_defines_phase3a_check_constraints_indexes() -> None:
    expected_checks = {
        "delivery_ledger": {
            "ck_delivery_ledger_status",
            "ck_delivery_ledger_transport",
            "ck_delivery_ledger_record_count",
            "ck_delivery_ledger_attempt_count",
            "ck_delivery_ledger_http_status",
            "ck_delivery_ledger_payload_ref",
            "ck_delivery_ledger_lease",
            "ck_delivery_ledger_completion",
        },
        "raw_event_audit": {
            "ck_raw_event_audit_status",
            "ck_raw_event_audit_payload_bytes",
            "ck_raw_event_audit_http_status",
            "ck_raw_event_audit_payload_ref",
        },
        "global_entity_map": {"ck_gem_entity_type"},
        "service_orders": {
            "ck_service_orders_status",
            "ck_service_orders_type",
            "ck_service_orders_completion",
        },
        "work_orders": {
            "ck_work_orders_status",
            "ck_work_orders_priority",
            "ck_work_orders_completion",
        },
    }
    for table_name, check_names in expected_checks.items():
        table = Base.metadata.tables[table_name]
        actual_checks = {
            c.name for c in table.constraints if isinstance(c, CheckConstraint) and c.name
        }
        assert check_names.issubset(actual_checks), (
            f"Missing CHECK constraints on {table_name}: {check_names - actual_checks}"
        )

    raw_table = Base.metadata.tables["raw_event_audit"]
    assert raw_table.c.payload_sha256.unique is not True
    assert "uq_raw_event_audit_dedup_key" in {idx.name for idx in raw_table.indexes}

    dlv_indexes = {idx.name for idx in Base.metadata.tables["delivery_ledger"].indexes}
    assert "ix_delivery_ledger_inflight_lease" in dlv_indexes
    assert "ix_delivery_ledger_source_ref" in dlv_indexes

    for table_name in (
        "global_entity_map",
        "service_orders",
        "work_orders",
        "delivery_ledger",
    ):
        assert Base.metadata.tables[table_name].c.updated_at_utc.onupdate is None


@pytest.mark.unit
def test_raw_event_audit_guards_block_sha_mutation_regression() -> None:
    raw = RawEventAudit.received(
        source_system="sap_isu",
        event_type="order.created",
        payload_sha256="a" * 64,
        payload_bytes=100,
        received_at_utc=_utc(1),
        request_payload_json={"k": 1},
    ).unwrap()
    rec = raw_event_audit_to_record(raw)
    norm = raw.mark_normalized(
        processed_at_utc=_utc(2), response_payload_json={"ok": True}
    ).unwrap()

    assert validate_raw_event_update(rec, norm) is None
    apply_raw_event_update(rec, norm)
    assert rec.status == RawEventStatus.NORMALIZED.value
    assert rec.response_payload_json == {"ok": True}

    tampered = replace(norm, payload_sha256="b" * 64)
    err_sha = validate_raw_event_update(rec, tampered)
    assert err_sha is not None
    assert err_sha.code == "RAW_EVENT_PAYLOAD_IMMUTABLE"

    regressed = replace(norm, status=RawEventStatus.QUARANTINED)
    err_tr = validate_raw_event_update(rec, regressed)
    assert err_tr is not None
    assert err_tr.code == "INVALID_RAW_EVENT_TRANSITION"


@pytest.mark.unit
def test_gem_guards_enforce_immutability_staleness_non_clobbering_sync_hash() -> None:
    gem = GlobalEntityMapEntry.create(
        entity_type=GemEntityType.SERVICE_ORDER,
        canonical_id="ig_sro_1",
        external_system="sap_isu",
        external_id="SAP-1",
        now_utc=_utc(2),
        last_synced_hash="a" * 64,
        last_synced_at_utc=_utc(2),
    ).unwrap()
    rec = gem_entry_to_record(gem)

    diff_ext = GlobalEntityMapEntry.create(
        entity_type=GemEntityType.SERVICE_ORDER,
        canonical_id="ig_sro_1",
        external_system="sap_isu",
        external_id="SAP-2",
        now_utc=_utc(3),
    ).unwrap()
    err_imm = validate_gem_upsert(rec, diff_ext)
    assert err_imm is not None
    assert err_imm.code == "GEM_EXTERNAL_ID_IMMUTABLE"

    stale = GlobalEntityMapEntry.create(
        entity_type=GemEntityType.SERVICE_ORDER,
        canonical_id="ig_sro_1",
        external_system="sap_isu",
        external_id="SAP-1",
        now_utc=_utc(1),
    ).unwrap()
    err_stale = validate_gem_upsert(rec, stale)
    assert err_stale is not None
    assert err_stale.code == "STALE_GEM_UPDATE"

    # Incoming None last_synced_hash MUST NOT wipe existing persisted hash (M4)
    no_hash = GlobalEntityMapEntry.create(
        entity_type=GemEntityType.SERVICE_ORDER,
        canonical_id="ig_sro_1",
        external_system="sap_isu",
        external_id="SAP-1",
        now_utc=_utc(3),
    ).unwrap()
    assert validate_gem_upsert(rec, no_hash) is None
    apply_gem_sync_update(rec, no_hash)
    assert rec.last_synced_hash == "a" * 64
    assert rec.updated_at_utc == _utc(3)

    # Incoming non-None last_synced_hash updates hash & sync timestamp
    with_new_hash = gem.with_sync_state(synced_hash="f" * 64, synced_at_utc=_utc(3)).unwrap()
    apply_gem_sync_update(rec, with_new_hash)
    assert rec.last_synced_hash == "f" * 64
    assert rec.last_synced_at_utc == _utc(3)

    # Explicit reassignment clears stale last_synced_hash (M2)
    reassigned = gem.with_reassigned_external_id(
        new_external_id="SAP-NEW", updated_at_utc=_utc(4)
    ).unwrap()
    apply_gem_reassignment(rec, reassigned)
    assert rec.external_id == "SAP-NEW"
    assert rec.last_synced_hash is None
    assert rec.last_synced_at_utc is None


@pytest.mark.unit
def test_service_order_work_order_guards_enforce_staleness_terminal_states() -> None:
    so = ServiceOrder.create(
        external_order_id="SO-1",
        service_point_id="SP-1",
        order_type=ServiceOrderType.MOVE_IN,
        requested_at_utc=_utc(1),
        updated_at_utc=_utc(2),
    ).unwrap()
    so_rec = service_order_to_record(so)

    stale_so = replace(so, updated_at_utc=_utc(1))
    err_so_stale = validate_service_order_upsert(so_rec, stale_so)
    assert err_so_stale is not None
    assert err_so_stale.code == "STALE_ORDER_UPDATE"

    done_so = so.mark_completed(completed_at_utc=_utc(3)).unwrap()
    assert validate_service_order_upsert(so_rec, done_so) is None
    apply_service_order_update(so_rec, done_so)
    assert so_rec.status == ServiceOrderStatus.COMPLETED.value

    reg_so = replace(done_so, status=ServiceOrderStatus.RECEIVED, updated_at_utc=_utc(4))
    err_so_reg = validate_service_order_upsert(so_rec, reg_so)
    assert err_so_reg is not None
    assert err_so_reg.code == "INVALID_SERVICE_ORDER_TRANSITION"

    wo = WorkOrder.create(
        external_work_order_id="WO-1",
        service_point_id="SP-1",
        work_type="REPAIR",
        created_at_utc=_utc(1),
        updated_at_utc=_utc(2),
    ).unwrap()
    wo_rec = work_order_to_record(wo)

    stale_wo = replace(wo, updated_at_utc=_utc(1))
    err_wo_stale = validate_work_order_upsert(wo_rec, stale_wo)
    assert err_wo_stale is not None
    assert err_wo_stale.code == "STALE_ORDER_UPDATE"

    done_wo = wo.mark_completed(completed_at_utc=_utc(3)).unwrap()
    assert validate_work_order_upsert(wo_rec, done_wo) is None
    apply_work_order_update(wo_rec, done_wo)
    assert wo_rec.status == WorkOrderStatus.COMPLETED.value

    reg_wo = replace(done_wo, status=WorkOrderStatus.OPEN, updated_at_utc=_utc(4))
    err_wo_reg = validate_work_order_upsert(wo_rec, reg_wo)
    assert err_wo_reg is not None
    assert err_wo_reg.code == "INVALID_WORK_ORDER_TRANSITION"


@pytest.mark.unit
def test_delivery_ledger_claim_final_guards_enforce_fencing_leases() -> None:
    dlv = DeliveryLedgerEntry.in_flight(
        idempotency_key="sap:so:1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="ig_sro_1",
        payload_sha256="e" * 64,
        record_count=1,
        created_at_utc=_utc(1),
        lease_seconds=60,
        request_payload_json={"OrderId": "1"},
    ).unwrap()

    assert validate_delivery_claim_input(dlv, now_utc=_utc(1)).unwrap() == _utc(1)
    assert (
        validate_delivery_claim_input(dlv, now_utc=datetime(2026, 11, 1, 1, 0)).unwrap_err().code
        == "NAIVE_TIMESTAMP"
    )
    retrying = dlv.mark_retrying(
        error_code="HTTP_503", error_detail="busy", updated_at_utc=_utc(2)
    ).unwrap()
    assert (
        validate_delivery_claim_input(retrying, now_utc=_utc(2)).unwrap_err().code
        == "INVALID_CLAIM_STATE"
    )

    rec = delivery_ledger_to_record(dlv)

    # Payload mismatch rejected
    mismatch = replace(dlv, payload_sha256="a" * 64)
    assert (
        evaluate_existing_delivery_claim(rec, mismatch, current_utc=_utc(1)).unwrap_err().code
        == "IDEMPOTENCY_KEY_PAYLOAD_MISMATCH"
    )

    # Active vs expired IN_FLIGHT
    assert (
        evaluate_existing_delivery_claim(rec, dlv, current_utc=_utc(1) + timedelta(seconds=10))
        .unwrap()
        .outcome
        is DeliveryClaimOutcome.ALREADY_IN_FLIGHT
    )
    assert (
        evaluate_existing_delivery_claim(rec, dlv, current_utc=_utc(1) + timedelta(seconds=120))
        .unwrap()
        .outcome
        is DeliveryClaimOutcome.STALE_IN_FLIGHT_REQUIRES_RECONCILIATION
    )

    # Finalize RETRYING -> reclaim increments attempt_count -> stale attempt_count fenced (C4)
    assert validate_delivery_final_update(rec, retrying) is None
    apply_delivery_final_update(rec, retrying)
    assert rec.status == DeliveryStatus.RETRYING.value
    assert validate_delivery_final_update(rec, retrying) is not None

    # Stale timestamp on reclaim returns INVALID_TIMESTAMP_ORDER
    assert (
        evaluate_existing_delivery_claim(rec, dlv, current_utc=_utc(0)).unwrap_err().code
        == "INVALID_TIMESTAMP_ORDER"
    )

    reclaim_res = evaluate_existing_delivery_claim(rec, dlv, current_utc=_utc(3)).unwrap()
    assert reclaim_res.outcome is DeliveryClaimOutcome.RECLAIMED_AFTER_FAILURE
    assert reclaim_res.entry.attempt_count == 2
    apply_delivery_reclaim_update(rec, reclaim_res.entry)
    assert rec.attempt_count == 2

    stale_done = dlv.mark_delivered(delivered_at_utc=_utc(4), external_ack_id="OLD").unwrap()
    err_fenced = validate_delivery_final_update(rec, stale_done)
    assert err_fenced is not None
    assert err_fenced.code == "STALE_DELIVERY_ATTEMPT"

    real_done = reclaim_res.entry.mark_delivered(
        delivered_at_utc=_utc(4), external_ack_id="NEW"
    ).unwrap()
    assert validate_delivery_final_update(rec, real_done) is None
    apply_delivery_final_update(rec, real_done)
    assert rec.status == DeliveryStatus.DELIVERED.value

    err_already = validate_delivery_final_update(rec, real_done)
    assert err_already is not None
    assert err_already.code == "DELIVERY_ALREADY_FINALIZED"

    assert (
        evaluate_existing_delivery_claim(rec, dlv, current_utc=_utc(5)).unwrap().outcome
        is DeliveryClaimOutcome.ALREADY_DELIVERED
    )
    assert validate_delivery_final_input(dlv) is not None
    assert validate_delivery_final_input(real_done) is None


@pytest.mark.unit
def test_sql_statement_builders_emit_for_update_populate_existing_on_conflict() -> None:
    lock_stmts = (
        build_lock_raw_event_stmt("ig_raw_1"),
        build_lock_gem_stmt(
            entity_type=GemEntityType.SERVICE_ORDER,
            canonical_id="ig_sro_1",
            external_system="SAP_ISU",
        ),
        build_lock_service_order_stmt("SO-1"),
        build_lock_work_order_stmt("WO-1"),
        build_lock_delivery_by_key_stmt("sap:so:1"),
        build_lock_delivery_by_id_stmt("ig_dlv_1"),
    )
    for stmt in lock_stmts:
        assert stmt.get_execution_options().get("populate_existing") is True
        compiled = str(stmt.compile())
        assert "FOR UPDATE" in compiled

    gem = GlobalEntityMapEntry.create(
        entity_type=GemEntityType.SERVICE_ORDER,
        canonical_id="ig_sro_1",
        external_system="sap_isu",
        external_id="SAP-1",
        now_utc=_utc(1),
    ).unwrap()
    so = ServiceOrder.create(
        external_order_id="SO-1",
        service_point_id="SP-1",
        order_type=ServiceOrderType.MOVE_IN,
        requested_at_utc=_utc(1),
    ).unwrap()
    wo = WorkOrder.create(
        external_work_order_id="WO-1",
        service_point_id="SP-1",
        work_type="REPAIR",
        created_at_utc=_utc(1),
    ).unwrap()
    dlv = DeliveryLedgerEntry.in_flight(
        idempotency_key="sap:so:1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="ig_sro_1",
        payload_sha256="e" * 64,
        record_count=1,
        created_at_utc=_utc(1),
        request_payload_json={"OrderId": "1"},
    ).unwrap()

    for insert_stmt in (
        build_gem_insert_stmt(gem),
        build_service_order_insert_stmt(so),
        build_work_order_insert_stmt(wo),
        build_delivery_insert_stmt(dlv),
    ):
        compiled_insert = str(insert_stmt.compile())
        assert "ON CONFLICT" in compiled_insert
        assert "DO NOTHING" in compiled_insert

    # Verify read query builders compile cleanly with expected WHERE predicates
    assert "payload_sha256" in str(build_raw_event_by_sha_stmt("A" * 64).compile())
    assert "external_dedup_key" in str(
        build_raw_event_by_dedup_stmt(
            source_system="sap", event_type="evt", external_dedup_key="k1"
        ).compile()
    )
    assert "external_id" in str(
        build_gem_by_external_stmt(
            entity_type=GemEntityType.SERVICE_ORDER,
            external_system="sap_isu",
            external_id="SAP-1",
        ).compile()
    )
    assert "canonical_id" in str(
        build_gem_by_canonical_stmt(
            entity_type=GemEntityType.SERVICE_ORDER,
            canonical_id="ig_sro_1",
            external_system="sap_isu",
        ).compile()
    )
    assert "ORDER BY" in str(
        build_gem_list_stmt(
            entity_type=GemEntityType.SERVICE_ORDER, canonical_id="ig_sro_1"
        ).compile()
    )
    assert "external_order_id" in str(build_service_order_by_external_stmt("SO-1").compile())
    assert "external_work_order_id" in str(build_work_order_by_external_stmt("WO-1").compile())
    assert "idempotency_key" in str(build_delivery_by_key_stmt("sap:so:1").compile())
    assert "LIMIT" in str(
        build_delivery_by_source_ref_stmt(
            source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
            source_ref_id="ig_sro_1",
            limit=100,
        ).compile()
    )
    assert (
        invalid_source_event_error(source_event_id="ig_raw_bad", entity_label="ServiceOrder").code
        == "INVALID_SOURCE_EVENT_REFERENCE"
    )
    raw_sample = RawEventAudit.received(
        source_system="sap_isu",
        event_type="order.created",
        payload_sha256="a" * 64,
        payload_bytes=10,
        received_at_utc=_utc(1),
        request_payload_json={"k": 1},
    ).unwrap()
    assert duplicate_raw_event_error(raw_sample).code == "DUPLICATE_RAW_EVENT"
    assert (
        gem_conflict_error(
            entity_type=GemEntityType.SERVICE_ORDER,
            external_system="sap_isu",
            external_id="SAP-1",
            constraint_name="uq_gem_external",
        ).code
        == "GEM_CONFLICT"
    )
    assert (
        gem_not_found_error(
            entity_type=GemEntityType.SERVICE_ORDER,
            canonical_id="ig_sro_1",
            external_system="sap_isu",
        ).code
        == "GEM_NOT_FOUND"
    )
    assert (
        entity_conflict_error(
            code="SERVICE_ORDER_CONFLICT", entity_label="ServiceOrder", entity_id="ig_sro_1"
        ).code
        == "SERVICE_ORDER_CONFLICT"
    )
    assert (
        upsert_race_error(code="GEM_UPSERT_RACE", entity_label="GEM", key_value="ig_sro_1").code
        == "GEM_UPSERT_RACE"
    )
    assert delivery_not_found_error("ig_dlv_missing").code == "DELIVERY_NOT_FOUND"


@pytest.mark.unit
def test_meter_asset_scd2_guards_sql_builders_enforce_strict_ordering() -> None:
    v1 = MeterAsset.create(
        meter_serial="MTR-1",
        hes_vendor=HesVendor.ZONOS.value,
        hes_endpoint_key="zonos_west",
        hes_device_id="DEV-1",
        iana_timezone="UTC",
        effective_from_utc=_utc(1),
    ).unwrap()
    v2 = MeterAsset.create(
        meter_serial="MTR-1",
        hes_vendor=HesVendor.ZONOS.value,
        hes_endpoint_key="zonos_west",
        hes_device_id="DEV-2",
        iana_timezone="UTC",
        effective_from_utc=_utc(2),
    ).unwrap()
    rec = meter_asset_to_record(v1)
    assert validate_scd2_transition(rec, v1) is not None
    assert validate_scd2_transition(rec, v2) is None
    close_scd2_record(rec, v2)
    assert rec.is_current is False
    assert rec.effective_to_utc == _utc(2)

    assert "is_current" in str(build_current_meter_stmt("MTR-1").compile())
    lock_meter = build_lock_current_meter_stmt("MTR-1")
    assert lock_meter.get_execution_options().get("populate_existing") is True
    assert "FOR UPDATE" in str(lock_meter.compile())
    assert "effective_from_utc" in str(build_effective_at_meter_stmt("MTR-1", _utc(2)).compile())
    assert "LIMIT" in str(
        build_list_current_meters_stmt(
            HesVendor.ZONOS.value, "zonos_west", limit=50, after_id="ig_mtr_0"
        ).compile()
    )
