"""Pure zero-mock unit tests for transactional canonical models, GEM, and DeliveryLedgerEntry."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from audit import (
    INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES,
    RawEventAudit,
    RawEventStatus,
)
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
    DeliveryTransport,
)
from energy.entities.models import (
    DeliverySourceRefType,
    GemEntityType,
    ServiceOrder,
    ServiceOrderStatus,
    ServiceOrderType,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderStatus,
)
from entity_map import GlobalEntityMapEntry


def _utc(hour: int = 0) -> datetime:
    return datetime(2026, 11, 1, hour, 0, tzinfo=UTC)


@pytest.mark.unit
def test_raw_event_audit_enforces_state_machine_inline_cap() -> None:
    evt = RawEventAudit.received(
        source_system="sap_isu",
        event_type="service_order.created",
        payload_sha256="A" * 64,
        payload_bytes=512,
        received_at_utc=_utc(1),
        external_dedup_key="sap-evt-100",
        correlation_id="corr-1",
        http_status_code=202,
        request_payload_json={"order_id": "SO-1"},
    ).unwrap()
    assert evt.id.startswith("ig_raw_")
    assert evt.payload_sha256 == "a" * 64
    assert evt.external_dedup_key == "sap-evt-100"
    assert evt.status is RawEventStatus.RECEIVED

    norm = evt.mark_normalized(
        processed_at_utc=_utc(2),
        http_status_code=200,
        response_payload_json={"accepted": True},
    ).unwrap()
    assert norm.status is RawEventStatus.NORMALIZED
    assert norm.response_payload_json == {"accepted": True}

    # NORMALIZED is terminal — cannot regress to QUARANTINED or FAILED!
    assert (
        norm.mark_quarantined(reason_code="BAD", processed_at_utc=_utc(3)).unwrap_err().code
        == "INVALID_RAW_EVENT_TRANSITION"
    )
    assert (
        norm.mark_failed(error_code="ERR", processed_at_utc=_utc(3)).unwrap_err().code
        == "INVALID_RAW_EVENT_TRANSITION"
    )

    quar = evt.mark_quarantined(
        reason_code="MALFORMED_RECORD_SCHEMA",
        processed_at_utc=_utc(3),
    ).unwrap()
    assert quar.status is RawEventStatus.QUARANTINED
    assert quar.quarantine_reason_code == "MALFORMED_RECORD_SCHEMA"

    # Reprocessing QUARANTINED -> NORMALIZED succeeds
    recovered = quar.mark_normalized(processed_at_utc=_utc(4)).unwrap()
    assert recovered.status is RawEventStatus.NORMALIZED

    # mark_failed reaches RawEventStatus.FAILED
    failed = evt.mark_failed(error_code="PARSE_TIMEOUT", processed_at_utc=_utc(2)).unwrap()
    assert failed.status is RawEventStatus.FAILED
    assert failed.quarantine_reason_code == "PARSE_TIMEOUT"

    # Monotonic timestamp check
    assert (
        evt.mark_normalized(processed_at_utc=_utc(0)).unwrap_err().code == "INVALID_TIMESTAMP_ORDER"
    )

    # Inline 100 KiB cap enforced
    assert (
        RawEventAudit.received(
            source_system="sap_isu",
            event_type="bulk.event",
            payload_sha256="a" * 64,
            payload_bytes=INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES + 1,
            received_at_utc=_utc(1),
            request_payload_json={"too_big": True},
        )
        .unwrap_err()
        .code
        == "INLINE_PAYLOAD_TOO_LARGE"
    )


@pytest.mark.unit
def test_raw_event_audit_rejects_invalid_inputs() -> None:
    assert (
        RawEventAudit.received(
            source_system=" ",
            event_type="e",
            payload_sha256="a" * 64,
            payload_bytes=10,
            received_at_utc=_utc(),
            request_payload_json={"x": 1},
        )
        .unwrap_err()
        .code
        == "INVALID_RAW_EVENT_METADATA"
    )
    assert (
        RawEventAudit.received(
            source_system="sap",
            event_type="e",
            payload_sha256="short",
            payload_bytes=10,
            received_at_utc=_utc(),
            request_payload_json={"x": 1},
        )
        .unwrap_err()
        .code
        == "INVALID_PAYLOAD_SHA256"
    )
    assert (
        RawEventAudit.received(
            source_system="sap",
            event_type="e",
            payload_sha256="a" * 64,
            payload_bytes=-1,
            received_at_utc=_utc(),
            request_payload_json={"x": 1},
        )
        .unwrap_err()
        .code
        == "INVALID_PAYLOAD_BYTES"
    )
    assert (
        RawEventAudit.received(
            source_system="sap",
            event_type="e",
            payload_sha256="a" * 64,
            payload_bytes=10,
            received_at_utc=datetime(2026, 11, 1, 0, 0),
            request_payload_json={"x": 1},
        )
        .unwrap_err()
        .code
        == "NAIVE_TIMESTAMP"
    )
    assert (
        RawEventAudit.received(
            source_system="sap",
            event_type="e",
            payload_sha256="a" * 64,
            payload_bytes=10,
            received_at_utc=_utc(),
            http_status_code=999,
            request_payload_json={"x": 1},
        )
        .unwrap_err()
        .code
        == "INVALID_HTTP_STATUS_CODE"
    )
    assert (
        RawEventAudit.received(
            source_system="sap",
            event_type="e",
            payload_sha256="a" * 64,
            payload_bytes=10,
            received_at_utc=_utc(),
            bronze_uri=" ",
        )
        .unwrap_err()
        .code
        == "MISSING_RAW_PAYLOAD_REFERENCE"
    )

    valid = RawEventAudit.received(
        source_system="sap",
        event_type="e",
        payload_sha256="a" * 64,
        payload_bytes=10,
        received_at_utc=_utc(),
        bronze_uri="memory://cell/bronze/raw.json",
    ).unwrap()
    assert (
        valid.mark_normalized(processed_at_utc=datetime(2026, 11, 1, 1, 0)).unwrap_err().code
        == "NAIVE_TIMESTAMP"
    )
    assert (
        valid.mark_quarantined(reason_code=" ", processed_at_utc=_utc(1)).unwrap_err().code
        == "INVALID_QUARANTINE_REASON"
    )
    assert (
        valid.mark_failed(error_code=" ", processed_at_utc=_utc(1)).unwrap_err().code
        == "INVALID_FAILURE_REASON"
    )


@pytest.mark.unit
def test_global_entity_map_entry_tracks_sync_hash_reassignment() -> None:
    entry = GlobalEntityMapEntry.create(
        entity_type=GemEntityType.SERVICE_POINT,
        canonical_id="ig_sp_001",
        external_system="SAP_ISU",
        external_id="SAP-INST-44012",
        now_utc=_utc(1),
        last_synced_hash="b" * 64,
        last_synced_at_utc=_utc(1),
    ).unwrap()
    assert entry.id.startswith("ig_gem_")
    assert entry.external_system == "sap_isu"

    updated = entry.with_sync_state(synced_hash="c" * 64, synced_at_utc=_utc(2)).unwrap()
    assert updated.last_synced_hash == "c" * 64
    assert updated.last_synced_at_utc == _utc(2)

    reassigned = updated.with_reassigned_external_id(
        new_external_id="SAP-INST-99999", updated_at_utc=_utc(3)
    ).unwrap()
    assert reassigned.external_id == "SAP-INST-99999"
    assert reassigned.last_synced_hash is None
    assert reassigned.last_synced_at_utc is None
    assert (
        updated.with_reassigned_external_id(
            new_external_id="SAP-INST-99999", updated_at_utc=_utc(1)
        )
        .unwrap_err()
        .code
        == "INVALID_TIMESTAMP_ORDER"
    )
    assert (
        updated.with_reassigned_external_id(new_external_id=" ", updated_at_utc=_utc(3))
        .unwrap_err()
        .code
        == "INVALID_GEM_MAPPING"
    )

    assert (
        GlobalEntityMapEntry.create(
            entity_type=GemEntityType.WORK_ORDER,
            canonical_id=" ",
            external_system="sap",
            external_id="x",
            now_utc=_utc(),
        )
        .unwrap_err()
        .code
        == "INVALID_GEM_MAPPING"
    )
    assert (
        GlobalEntityMapEntry.create(
            entity_type=GemEntityType.WORK_ORDER,
            canonical_id="ig_wko_1",
            external_system="sap",
            external_id="x",
            now_utc=datetime(2026, 11, 1, 0, 0),
        )
        .unwrap_err()
        .code
        == "NAIVE_TIMESTAMP"
    )
    assert (
        GlobalEntityMapEntry.create(
            entity_type=GemEntityType.WORK_ORDER,
            canonical_id="ig_wko_1",
            external_system="sap",
            external_id="x",
            now_utc=_utc(),
            last_synced_hash="bad",
        )
        .unwrap_err()
        .code
        == "INVALID_SYNC_HASH"
    )
    assert (
        entry.with_sync_state(synced_hash="bad", synced_at_utc=_utc(3)).unwrap_err().code
        == "INVALID_SYNC_HASH"
    )


@pytest.mark.unit
def test_service_order_enforces_state_machine_completion_invariants() -> None:
    so = ServiceOrder.create(
        external_order_id="CIS-SO-100",
        service_point_id="SP-100",
        order_type=ServiceOrderType.METER_SWAP,
        requested_at_utc=_utc(1),
        scheduled_at_utc=_utc(2),
        meter_serial="MTR-99",
        premise_id="PRM-1",
        correlation_id="corr-so",
        source_event_id="ig_raw_1",
        payload={"old_meter": "MTR-98"},
    ).unwrap()
    assert so.id.startswith("ig_sro_")
    assert so.status is ServiceOrderStatus.RECEIVED

    validated = so.mark_validated(updated_at_utc=_utc(2)).unwrap()
    dispatched = validated.mark_dispatched(updated_at_utc=_utc(3)).unwrap()
    completed = dispatched.mark_completed(completed_at_utc=_utc(4)).unwrap()
    assert completed.status is ServiceOrderStatus.COMPLETED
    assert completed.completed_at_utc == _utc(4)

    # Terminal COMPLETED cannot regress
    assert (
        completed.mark_failed(updated_at_utc=_utc(5)).unwrap_err().code
        == "INVALID_SERVICE_ORDER_TRANSITION"
    )
    assert (
        completed.mark_cancelled(updated_at_utc=_utc(5)).unwrap_err().code
        == "INVALID_SERVICE_ORDER_TRANSITION"
    )

    completed_default = ServiceOrder.create(
        external_order_id="SO-COMP-DEFAULT",
        service_point_id="SP-1",
        order_type=ServiceOrderType.MOVE_IN,
        requested_at_utc=_utc(1),
        status=ServiceOrderStatus.COMPLETED,
        completed_at_utc=_utc(4),
    ).unwrap()
    assert completed_default.updated_at_utc == _utc(4)

    # COMPLETED without completed_at_utc rejected; non-COMPLETED with completed_at_utc rejected
    assert (
        ServiceOrder.create(
            external_order_id="SO-BAD-1",
            service_point_id="SP-1",
            order_type=ServiceOrderType.MOVE_IN,
            requested_at_utc=_utc(1),
            status=ServiceOrderStatus.COMPLETED,
        )
        .unwrap_err()
        .code
        == "INVALID_SERVICE_ORDER_COMPLETION_STATE"
    )
    assert (
        ServiceOrder.create(
            external_order_id="SO-BAD-2",
            service_point_id="SP-1",
            order_type=ServiceOrderType.MOVE_IN,
            requested_at_utc=_utc(1),
            status=ServiceOrderStatus.RECEIVED,
            completed_at_utc=_utc(2),
        )
        .unwrap_err()
        .code
        == "INVALID_SERVICE_ORDER_COMPLETION_STATE"
    )
    assert (
        ServiceOrder.create(
            external_order_id="SO-BAD-3",
            service_point_id="SP-1",
            order_type=ServiceOrderType.MOVE_IN,
            requested_at_utc=_utc(2),
            updated_at_utc=_utc(1),
        )
        .unwrap_err()
        .code
        == "INVALID_TIMESTAMP_ORDER"
    )


@pytest.mark.unit
def test_work_order_enforces_priority_enum_state_machine() -> None:
    wo = WorkOrder.create(
        external_work_order_id="MAX-WO-42",
        service_point_id="SP-100",
        work_type="TRANSFORMER_REPAIR",
        created_at_utc=_utc(1),
        priority=WorkOrderPriority.EMERGENCY,
        meter_serial="MTR-99",
        premise_id="PRM-1",
    ).unwrap()
    assert wo.id.startswith("ig_wko_")
    assert wo.priority is WorkOrderPriority.EMERGENCY

    assigned = wo.assign_crew(assigned_crew="CREW-A", updated_at_utc=_utc(2)).unwrap()
    in_prog = assigned.mark_in_progress(updated_at_utc=_utc(3)).unwrap()
    done = in_prog.mark_completed(completed_at_utc=_utc(4)).unwrap()
    assert done.status is WorkOrderStatus.COMPLETED
    assert done.completed_at_utc == _utc(4)

    wo_done_default = WorkOrder.create(
        external_work_order_id="WO-COMP-DEFAULT",
        service_point_id="SP-1",
        work_type="CHECK",
        created_at_utc=_utc(1),
        status=WorkOrderStatus.COMPLETED,
        completed_at_utc=_utc(5),
    ).unwrap()
    assert wo_done_default.updated_at_utc == _utc(5)

    assert (
        done.mark_cancelled(updated_at_utc=_utc(5)).unwrap_err().code
        == "INVALID_WORK_ORDER_TRANSITION"
    )
    assert (
        WorkOrder.create(
            external_work_order_id="WO-1",
            service_point_id="SP-1",
            work_type="CHECK",
            created_at_utc=_utc(),
            priority=9,
        )
        .unwrap_err()
        .code
        == "INVALID_WORK_ORDER_PRIORITY"
    )
    assert (
        WorkOrder.create(
            external_work_order_id="WO-1",
            service_point_id="SP-1",
            work_type="CHECK",
            created_at_utc=_utc(),
            priority=True,
        )
        .unwrap_err()
        .code
        == "INVALID_WORK_ORDER_PRIORITY"
    )
    assert (
        WorkOrder.create(
            external_work_order_id="WO-1",
            service_point_id="SP-1",
            work_type="CHECK",
            created_at_utc=_utc(1),
            status=WorkOrderStatus.COMPLETED,
        )
        .unwrap_err()
        .code
        == "INVALID_WORK_ORDER_COMPLETION_STATE"
    )


@pytest.mark.unit
def test_delivery_ledger_entry_enforces_lease_reclaim_immutability() -> None:
    entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="sap:so:100",
        target_system="SAP_ISU",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="ig_sro_100",
        payload_sha256="e" * 64,
        record_count=1,
        created_at_utc=_utc(1),
        lease_seconds=120,
        request_payload_json={"OrderId": "100"},
    ).unwrap()
    assert entry.id.startswith("ig_dlv_")
    assert entry.status is DeliveryStatus.IN_FLIGHT
    assert entry.attempt_count == 1
    assert entry.is_lease_expired(now_utc=_utc(1) + timedelta(seconds=60)) is False
    assert entry.is_lease_expired(now_utc=_utc(1) + timedelta(seconds=120)) is True
    with pytest.raises(ValueError, match="timezone-aware"):
        entry.is_lease_expired(now_utc=datetime(2026, 11, 1, 2, 0))

    leaseless = DeliveryLedgerEntry(
        id=entry.id,
        idempotency_key=entry.idempotency_key,
        target_system=entry.target_system,
        transport=entry.transport,
        source_ref_type=entry.source_ref_type,
        source_ref_id=entry.source_ref_id,
        status=DeliveryStatus.IN_FLIGHT,
        attempt_count=1,
        payload_sha256=entry.payload_sha256,
        record_count=1,
        created_at_utc=entry.created_at_utc,
        updated_at_utc=entry.updated_at_utc,
        lease_expires_at_utc=None,
    )
    assert leaseless.is_lease_expired(now_utc=_utc(1)) is True
    assert (
        entry.mark_delivered(delivered_at_utc=_utc(0)).unwrap_err().code
        == "INVALID_TIMESTAMP_ORDER"
    )
    assert (
        entry.mark_retrying(error_code="HTTP_503", error_detail="busy", updated_at_utc=_utc(0))
        .unwrap_err()
        .code
        == "INVALID_TIMESTAMP_ORDER"
    )
    assert (
        entry.mark_failed(error_code="HTTP_400", error_detail="bad", failed_at_utc=_utc(0))
        .unwrap_err()
        .code
        == "INVALID_TIMESTAMP_ORDER"
    )

    # Reject empty payload reference (neither inline JSON nor outbound_payload_uri)
    assert (
        DeliveryLedgerEntry.in_flight(
            idempotency_key="k1",
            target_system="sap",
            transport=DeliveryTransport.REST,
            source_ref_type=DeliverySourceRefType.BATCH,
            source_ref_id="b1",
            payload_sha256="e" * 64,
            record_count=1,
            created_at_utc=_utc(),
        )
        .unwrap_err()
        .code
        == "MISSING_DELIVERY_PAYLOAD_REFERENCE"
    )

    # Mark RETRYING -> reclaim cleanly increments attempt_count & clears stale error/HTTP fields
    retrying = entry.mark_retrying(
        error_code="HTTP_503",
        error_detail="SAP maintenance window",
        updated_at_utc=_utc(2),
        http_status_code=503,
        response_payload_json={"error": "maintenance"},
    ).unwrap()
    assert retrying.status is DeliveryStatus.RETRYING
    assert retrying.http_status_code == 503
    assert retrying.lease_expires_at_utc is None

    # Cannot finalize directly from RETRYING without reclaiming first
    assert (
        retrying.mark_delivered(delivered_at_utc=_utc(3)).unwrap_err().code
        == "INVALID_DELIVERY_TRANSITION"
    )

    reclaimed = retrying.reclaim_in_flight(claimed_at_utc=_utc(3)).unwrap()
    assert reclaimed.status is DeliveryStatus.IN_FLIGHT
    assert reclaimed.attempt_count == 2
    assert reclaimed.http_status_code is None
    assert reclaimed.response_payload_json is None
    assert reclaimed.error_code is None

    delivered = reclaimed.mark_delivered(
        delivered_at_utc=_utc(4),
        external_ack_id="SAP-ACK-99",
        http_status_code=201,
        response_payload_json={"id": "SAP-ACK-99"},
    ).unwrap()
    assert delivered.status is DeliveryStatus.DELIVERED
    assert delivered.external_ack_id == "SAP-ACK-99"
    assert delivered.lease_expires_at_utc is None

    assert (
        delivered.mark_delivered(delivered_at_utc=_utc(5)).unwrap_err().code
        == "DELIVERY_ALREADY_FINALIZED"
    )
    assert (
        delivered.mark_failed(error_code="ERR", error_detail="x").unwrap_err().code
        == "DELIVERY_ALREADY_FINALIZED"
    )
    assert (
        delivered.reclaim_in_flight(claimed_at_utc=_utc(5)).unwrap_err().code
        == "INVALID_DELIVERY_RECLAIM"
    )
