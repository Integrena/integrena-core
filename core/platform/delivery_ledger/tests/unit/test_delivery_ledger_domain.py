"""Pure unit tests for platform/delivery_ledger domain invariants and mismatch diagnostics."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryLedgerRecord,
    DeliveryStatus,
    DeliveryTransport,
    IdempotencyPayloadMismatchError,
    delivery_ledger_to_record,
    evaluate_existing_delivery_claim,
)

_NOW = datetime(2026, 7, 1, 12, 0, tzinfo=UTC)
_SHA_A = "a" * 64
_SHA_B = "b" * 64


@pytest.mark.unit
def test_delivery_ledger_entry_rejects_overlong_source_ref_type() -> None:
    too_long = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-1",
        target_system="erp",
        transport=DeliveryTransport.REST,
        source_ref_type="X" * 33,
        source_ref_id="ord-1",
        payload_sha256=_SHA_A,
        record_count=1,
        request_payload_json={"ok": True},
        created_at_utc=_NOW,
    )
    assert too_long.is_err
    assert too_long.unwrap_err().code == "INVALID_DELIVERY_LEDGER_ENTRY"


@pytest.mark.unit
def test_delivery_ledger_entry_allocates_prefixed_id_when_blank_id_supplied() -> None:
    valid = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-2",
        target_system="erp",
        transport=DeliveryTransport.REST,
        source_ref_type="order",
        source_ref_id="ord-2",
        payload_sha256=_SHA_A,
        record_count=1,
        request_payload_json={"ok": True},
        created_at_utc=_NOW,
        entry_id="   ",
    ).unwrap()
    assert valid.id.startswith("ig_dlv_")
    assert valid.source_ref_type == "ORDER"


@pytest.mark.unit
def test_evaluate_existing_delivery_claim_populates_idempotency_key_on_mismatch() -> None:
    first = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-collision-1",
        target_system="erp",
        transport=DeliveryTransport.REST,
        source_ref_type="ORDER",
        source_ref_id="ord-1",
        payload_sha256=_SHA_A,
        record_count=1,
        request_payload_json={"v": 1},
        created_at_utc=_NOW,
    ).unwrap()
    incoming = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-collision-1",
        target_system="erp",
        transport=DeliveryTransport.REST,
        source_ref_type="ORDER",
        source_ref_id="ord-1",
        payload_sha256=_SHA_B,
        record_count=1,
        request_payload_json={"v": 2},
        created_at_utc=_NOW + timedelta(seconds=10),
    ).unwrap()
    existing_rec: DeliveryLedgerRecord = delivery_ledger_to_record(first)

    res = evaluate_existing_delivery_claim(
        existing_rec,
        incoming,
        current_utc=_NOW + timedelta(seconds=10),
    )
    assert res.is_err
    err = res.unwrap_err()
    assert isinstance(err, IdempotencyPayloadMismatchError)
    assert err.idempotency_key == "idem-collision-1"


@pytest.mark.unit
def test_delivery_ledger_entry_transitions_from_in_flight_to_delivered() -> None:
    entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-deliver-1",
        target_system="erp",
        transport=DeliveryTransport.REST,
        source_ref_type="ORDER",
        source_ref_id="ord-1",
        payload_sha256=_SHA_A,
        record_count=3,
        request_payload_json={"items": [1, 2, 3]},
        created_at_utc=_NOW,
    ).unwrap()
    delivered = entry.mark_delivered(
        delivered_at_utc=_NOW + timedelta(seconds=2),
        http_status_code=200,
        external_ack_id="ack-99",
    ).unwrap()
    assert delivered.status is DeliveryStatus.DELIVERED
    assert delivered.external_ack_id == "ack-99"
    assert delivered.lease_expires_at_utc is None


@pytest.mark.unit
def test_delivery_ledger_entry_clears_audit_spill_pending_on_finalize() -> None:
    entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-spill-1",
        target_system="erp",
        transport=DeliveryTransport.REST,
        source_ref_type="ORDER",
        source_ref_id="ord-1",
        payload_sha256=_SHA_A,
        record_count=1,
        request_payload_json={"_audit_spill_pending": True, "payload_bytes": 200_000},
        created_at_utc=_NOW,
    ).unwrap()
    delivered = entry.mark_delivered(
        delivered_at_utc=_NOW + timedelta(seconds=1),
        http_status_code=200,
        external_ack_id="ack-spill",
        outbound_payload_uri="memory://cell/audit/outbound_erp/2026-07-01/obj.json.zst",
    ).unwrap()
    assert delivered.request_payload_json is not None
    assert "_audit_spill_pending" not in delivered.request_payload_json
    assert delivered.request_payload_json.get("_audit_spilled") is True
