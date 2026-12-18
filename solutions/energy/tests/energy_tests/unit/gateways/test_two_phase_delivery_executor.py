"""SRP unit tests for TwoPhaseDeliveryExecutor claim, spill, retry, and reconciliation flows."""

from __future__ import annotations

import asyncio
import hashlib
import json
from datetime import UTC, datetime, timedelta

import pytest

from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryLedgerEntry,
    DeliveryStatus,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
    TwoPhaseDeliveryExecutor,
)
from energy.entities.models import DeliverySourceRefType
from security import REDACTED_VALUE
from seedwork import JsonDict, Result, TransientError
from storage.adapters import ObstoreObjectStorage

from ._transport_ledger_fakes import InMemoryDeliveryLedgerRepo


@pytest.mark.unit
async def test_two_phase_executor_persists_retrying_reclaims_replays_idempotently() -> None:
    repo = InMemoryDeliveryLedgerRepo()
    commits = 0

    async def _commit() -> None:
        nonlocal commits
        commits += 1

    executor = TwoPhaseDeliveryExecutor(repo, commit_fn=_commit)

    async def _send_503() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        return Result.fail(
            DeliveryTransportFailure(
                error=TransientError(
                    code="SAP_ISU_HTTP_ERROR",
                    message="503 busy Bearer topsecret123456",
                    remediation_hint="retry",
                ),
                http_status_code=503,
                response_payload_json={"detail": "down", "access_token": "secret-tok"},
                is_retryable=True,
                retry_after_seconds=10.0,
            )
        )

    req = DeliveryExecutionRequest(
        idempotency_key="sap:so:503",
        target_system="SAP_ISU",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="ig_sro_503",
        record_count=1,
        payload_bytes=b'{"order":"SO-503"}',
        request_payload_json={"order": "SO-503", "client_secret": "hide-me"},
    )
    assert (await executor.execute(req, _send_503)).is_err
    assert commits == 2

    persisted = await repo.get_by_idempotency_key("sap:so:503")
    assert persisted is not None
    assert persisted.target_system == "sap_isu"
    assert persisted.status is DeliveryStatus.RETRYING
    assert persisted.http_status_code == 503
    assert persisted.error_detail is not None
    assert "topsecret123456" not in persisted.error_detail
    assert persisted.response_payload_json == {"detail": "down", "access_token": REDACTED_VALUE}
    assert persisted.request_payload_json == {"order": "SO-503", "client_secret": REDACTED_VALUE}

    async def _send_ok() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        return Result.ok(
            DeliveryTransportOutcome(
                http_status_code=201,
                external_ack_id="SAP-ACK-503",
                response_payload_json={"id": "SAP-ACK-503"},
            )
        )

    ok_receipt = (await executor.execute(req, _send_ok)).unwrap()
    assert ok_receipt.external_ack_id == "SAP-ACK-503"
    assert ok_receipt.delivered_at_utc is not None

    replay_receipt = (await executor.execute(req, _send_ok)).unwrap()
    assert replay_receipt.was_idempotent_replay is True
    assert replay_receipt.delivered_at_utc == ok_receipt.delivered_at_utc


@pytest.mark.unit
async def test_two_phase_executor_spills_post_claim_with_authoritative_id_scrubs_raw_xml() -> None:
    storage = ObstoreObjectStorage.in_memory()
    repo = InMemoryDeliveryLedgerRepo()
    executor = TwoPhaseDeliveryExecutor(repo, audit_storage=storage, inline_max_bytes=64)

    # First attempt fails transiently after spilling; second attempt reclaims and keeps same URI (B6)
    big_req_payload: JsonDict = {"data": "x" * 120, "api_key": "secret-key"}
    big_req_bytes = json.dumps(big_req_payload).encode("utf-8")
    req = DeliveryExecutionRequest(
        idempotency_key="big:spill:1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.BATCH,
        source_ref_id="ig_bat_big",
        record_count=10,
        payload_bytes=big_req_bytes,
        request_payload_json=big_req_payload,
        payload_extension="xml",  # C10: JSON spill MUST use .json extension even if caller passed xml
    )

    async def _send_fail() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        return Result.fail(
            DeliveryTransportFailure(
                error=TransientError(code="ERR", message="retry", remediation_hint="retry"),
                is_retryable=True,
            )
        )

    async def _send_big_response() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        return Result.ok(
            DeliveryTransportOutcome(
                http_status_code=200,
                external_ack_id="ACK-BIG",
                response_payload_json={"items": "y" * 200, "token": "hide-me"},
            )
        )

    assert (await executor.execute(req, _send_fail)).is_err
    first_row = await repo.get_by_idempotency_key("big:spill:1")
    assert first_row is not None
    assert first_row.outbound_payload_uri is not None
    assert first_row.id in first_row.outbound_payload_uri
    assert ".json.zst" in first_row.outbound_payload_uri

    receipt = (await executor.execute(req, _send_big_response)).unwrap()
    assert receipt.outbound_payload_uri == first_row.outbound_payload_uri
    persisted = await repo.get_by_idempotency_key("big:spill:1")
    assert persisted is not None
    assert persisted.response_payload_json is not None
    assert persisted.response_payload_json.get("_response_spilled") is True

    # Raw XML bytes without request_payload_json MUST be scrubbed before spilling (C10)
    raw_xml = (
        b"<Envelope><Password>raw-xml-secret-99</Password><Data>"
        + (b"Z" * 100)
        + b"</Data></Envelope>"
    )
    raw_req = DeliveryExecutionRequest(
        idempotency_key="raw:xml:spill",
        target_system="itron",
        transport=DeliveryTransport.SOAP,
        source_ref_type=DeliverySourceRefType.BATCH,
        source_ref_id="ig_bat_xml",
        record_count=1,
        payload_bytes=raw_xml,
        request_payload_json=None,
        payload_extension="xml",
    )
    xml_receipt = (await executor.execute(raw_req, _send_big_response)).unwrap()
    assert xml_receipt.outbound_payload_uri is not None
    stored_xml = (await storage.get_bytes(xml_receipt.outbound_payload_uri)).unwrap()
    assert b"raw-xml-secret-99" not in stored_xml


@pytest.mark.unit
async def test_two_phase_executor_keeps_inflight_on_mid_send_cancel_exception() -> None:
    repo = InMemoryDeliveryLedgerRepo()
    executor = TwoPhaseDeliveryExecutor(repo)

    async def _raise_boom() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        raise RuntimeError("boom")

    async def _raise_cancel() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        raise asyncio.CancelledError

    crash_req = DeliveryExecutionRequest(
        idempotency_key="big:crash:1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="ig_sro_crash",
        record_count=1,
        payload_bytes=b"{}",
        request_payload_json={},
    )
    with pytest.raises(RuntimeError, match="boom"):
        await executor.execute(crash_req, _raise_boom)
    crashed = await repo.get_by_idempotency_key("big:crash:1")
    assert crashed is not None
    # B7: Uncertain external outcome stays IN_FLIGHT for lease-expiry reconciliation
    assert crashed.status is DeliveryStatus.IN_FLIGHT

    cancel_req = DeliveryExecutionRequest(
        idempotency_key="big:cancel:1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="ig_sro_cancel",
        record_count=1,
        payload_bytes=b"{}",
        request_payload_json={},
    )
    with pytest.raises(asyncio.CancelledError):
        await executor.execute(cancel_req, _raise_cancel)
    cancelled = await repo.get_by_idempotency_key("big:cancel:1")
    assert cancelled is not None
    assert cancelled.status is DeliveryStatus.IN_FLIGHT


@pytest.mark.unit
async def test_two_phase_executor_blocks_active_stale_inflight_rows() -> None:
    repo = InMemoryDeliveryLedgerRepo()
    executor = TwoPhaseDeliveryExecutor(repo)

    async def _send_ok() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        return Result.ok(DeliveryTransportOutcome(http_status_code=200, external_ack_id="OK"))

    stale_entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="sap:stale:1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="ig_sro_stale",
        payload_sha256=hashlib.sha256(b"{}").hexdigest(),
        record_count=1,
        created_at_utc=datetime.now(UTC) - timedelta(hours=1),
        lease_seconds=60,
        request_payload_json={},
    ).unwrap()
    repo.by_key[stale_entry.idempotency_key] = stale_entry
    assert (
        await executor.execute(
            DeliveryExecutionRequest(
                idempotency_key="sap:stale:1",
                target_system="sap_isu",
                transport=DeliveryTransport.REST,
                source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
                source_ref_id="ig_sro_stale",
                record_count=1,
                payload_bytes=b"{}",
                request_payload_json={},
            ),
            _send_ok,
        )
    ).unwrap_err().code == "DELIVERY_STALE_IN_FLIGHT_RECONCILIATION_REQUIRED"

    active_entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="sap:active:1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="ig_sro_active",
        payload_sha256=hashlib.sha256(b"{}").hexdigest(),
        record_count=1,
        created_at_utc=datetime.now(UTC),
        lease_seconds=300,
        request_payload_json={},
    ).unwrap()
    repo.by_key[active_entry.idempotency_key] = active_entry
    assert (
        await executor.execute(
            DeliveryExecutionRequest(
                idempotency_key="sap:active:1",
                target_system="sap_isu",
                transport=DeliveryTransport.REST,
                source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
                source_ref_id="ig_sro_active",
                record_count=1,
                payload_bytes=b"{}",
                request_payload_json={},
            ),
            _send_ok,
        )
    ).unwrap_err().code == "DELIVERY_ALREADY_IN_FLIGHT"
