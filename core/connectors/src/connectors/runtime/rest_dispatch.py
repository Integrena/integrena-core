"""Shared DRY idempotent REST dispatch and Claim-Check batch delivery helpers."""

from __future__ import annotations

import hashlib
import hmac
import json
from collections.abc import Callable, Mapping
from datetime import datetime

from connectors.contracts import (
    WireBatchDispatchRequest,
    WireOperationReceipt,
    WireOperationRequest,
)
from connectors.runtime.context import to_delivery_failure, utc_now
from connectors.runtime.headers import (
    ensure_aware_utc,
    merge_outbound_headers,
    resolve_relative_endpoint,
)
from delivery_ledger.domain import (
    DeliveryExecutionRequest,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from delivery_ledger.ports import DeliveryExecutorPort
from http_client.ports import HttpClientPort
from http_client.response_parsing import (
    build_http_status_failure,
    encode_inline_utf8_or_base64,
    extract_ack_id,
    is_success_http_status,
    try_parse_json_dict,
)
from seedwork import DomainError, JsonDict, Result, ValidationError
from storage.ports import ClaimCheckMode, ClaimCheckPort


async def execute_idempotent_rest_post(
    *,
    vendor: str,
    endpoint_url: str,
    http_client: HttpClientPort,
    delivery_executor: DeliveryExecutorPort,
    request: WireOperationRequest,
    auth_headers: Mapping[str, str],
    method: str = "POST",
    clock: Callable[[], datetime] = utc_now,
) -> Result[WireOperationReceipt, DomainError]:
    """Execute an idempotent REST POST/PUT/PATCH wrapped in the Two-Phase Delivery Ledger."""
    hdr_res = merge_outbound_headers(
        base_headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-Correlation-Id": request.correlation_id,
            "Idempotency-Key": request.idempotency_key,
        },
        auth_headers=auth_headers,
        untrusted_headers=request.extra_headers,
    )
    if hdr_res.is_err:
        return Result.fail(hdr_res.unwrap_err())
    headers = hdr_res.unwrap()

    payload_bytes = json.dumps(request.payload, sort_keys=True).encode("utf-8")

    async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        resp_res = await http_client.request(
            method,
            endpoint_url,
            headers=headers,
            content=payload_bytes,
        )
        if resp_res.is_err:
            return Result.fail(to_delivery_failure(resp_res.unwrap_err()))
        snap = resp_res.unwrap()
        resp_json = try_parse_json_dict(snap.body_bytes)
        if not is_success_http_status(snap.status_code):
            return Result.fail(
                to_delivery_failure(
                    build_http_status_failure(
                        error_code_prefix=f"CONNECTOR_{vendor.upper()}",
                        target_label=f"{vendor} connector",
                        snapshot=snap,
                        resp_json=resp_json,
                    )
                )
            )
        ack_id = extract_ack_id(resp_json, fallback=f"{vendor}:{request.source_ref_id}")
        return Result.ok(
            DeliveryTransportOutcome(
                http_status_code=snap.status_code,
                external_ack_id=ack_id,
                response_payload_json=resp_json,
            )
        )

    receipt_res = await delivery_executor.execute(
        DeliveryExecutionRequest(
            idempotency_key=request.idempotency_key,
            target_system=vendor,
            transport=DeliveryTransport.REST,
            source_ref_type=request.source_ref_type,
            source_ref_id=request.source_ref_id,
            correlation_id=request.correlation_id,
            record_count=request.record_count,
            payload_bytes=payload_bytes,
            request_payload_json=request.payload,
        ),
        _send,
    )
    if receipt_res.is_err:
        return Result.fail(receipt_res.unwrap_err())

    receipt = receipt_res.unwrap()
    return Result.ok(
        WireOperationReceipt(
            vendor=vendor,
            external_id=receipt.external_ack_id or f"{vendor}:{request.source_ref_id}",
            accepted_at_utc=receipt.delivered_at_utc or ensure_aware_utc(clock),
            http_status_code=receipt.http_status_code or 202,
            delivery_ledger_id=receipt.delivery_ledger_id,
            response_payload=dict(receipt.response_payload_json or {}),
        )
    )


async def execute_claim_check_rest_batch(
    *,
    vendor: str,
    endpoint_url: str,
    http_client: HttpClientPort,
    claim_check_router: ClaimCheckPort,
    delivery_executor: DeliveryExecutorPort,
    request: WireBatchDispatchRequest,
    auth_headers: Mapping[str, str],
    clock: Callable[[], datetime] = utc_now,
) -> Result[WireOperationReceipt, DomainError]:
    """Deliver a verified binary batch via inline REST or Object-Storage Claim-Check."""
    actual_sha = hashlib.sha256(request.payload_bytes).hexdigest()
    expected_sha = request.payload_sha256.strip().lower()
    if not hmac.compare_digest(actual_sha, expected_sha):
        return Result.fail(
            ValidationError(
                code="BATCH_PAYLOAD_DIGEST_MISMATCH",
                message=(
                    f"Batch '{request.batch_id}' payload SHA-256 ({actual_sha}) "
                    f"does not match expected digest ({expected_sha})."
                ),
                remediation_hint="Recompute payload_sha256 over the exact payload bytes.",
            )
        )
    hdr_res = merge_outbound_headers(
        base_headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-Correlation-Id": request.correlation_id,
            "Idempotency-Key": request.idempotency_key,
        },
        auth_headers=auth_headers,
        untrusted_headers=request.extra_headers,
    )
    if hdr_res.is_err:
        return Result.fail(hdr_res.unwrap_err())
    headers = hdr_res.unwrap()

    is_claim_check = len(request.payload_bytes) > claim_check_router.threshold_bytes
    transport = DeliveryTransport.OBJECT_CLAIM_CHECK if is_claim_check else DeliveryTransport.REST
    idem_suffix = hashlib.sha256(request.idempotency_key.encode("utf-8")).hexdigest()[:12]
    summary_payload: JsonDict = {
        "batch_id": request.batch_id,
        "format": request.format_name,
        "record_count": request.record_count,
        "payload_sha256": expected_sha,
        "payload_size_bytes": len(request.payload_bytes),
        "delivery_mode": "CLAIM_CHECK" if is_claim_check else "INLINE",
    }
    if request.metadata:
        summary_payload["metadata"] = dict(request.metadata)

    async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        body: JsonDict = dict(summary_payload)
        if is_claim_check:
            claim_res = await claim_check_router.route(
                stream_name=f"egress_{vendor}",
                payload_bytes=request.payload_bytes,
                extension=request.format_name,
                content_type="application/octet-stream",
                batch_id=f"{request.batch_id}-{idem_suffix}",
                partition_date_utc=ensure_aware_utc(clock),
            )
            if claim_res.is_err:
                return Result.fail(to_delivery_failure(claim_res.unwrap_err()))
            claim = claim_res.unwrap()
            if claim.mode is ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK:
                body["claim_check_uri"] = claim.claim_check_uri or ""
            else:
                encoded, encoding = encode_inline_utf8_or_base64(request.payload_bytes)
                body["inline_payload"] = encoded
                body["inline_payload_encoding"] = encoding
        else:
            encoded, encoding = encode_inline_utf8_or_base64(request.payload_bytes)
            body["inline_payload"] = encoded
            body["inline_payload_encoding"] = encoding

        resp_res = await http_client.request(
            "POST",
            endpoint_url,
            headers=headers,
            content=json.dumps(body, sort_keys=True).encode("utf-8"),
        )
        if resp_res.is_err:
            return Result.fail(to_delivery_failure(resp_res.unwrap_err()))
        snap = resp_res.unwrap()
        resp_json = try_parse_json_dict(snap.body_bytes)
        if not is_success_http_status(snap.status_code):
            return Result.fail(
                to_delivery_failure(
                    build_http_status_failure(
                        error_code_prefix=f"CONNECTOR_{vendor.upper()}",
                        target_label=f"{vendor} batch egress",
                        snapshot=snap,
                        resp_json=resp_json,
                    )
                )
            )
        ack_id = extract_ack_id(resp_json, fallback=f"{vendor}:{request.batch_id}")
        return Result.ok(
            DeliveryTransportOutcome(
                http_status_code=snap.status_code,
                external_ack_id=ack_id,
                response_payload_json=resp_json,
            )
        )

    receipt_res = await delivery_executor.execute(
        DeliveryExecutionRequest(
            idempotency_key=request.idempotency_key,
            target_system=vendor,
            transport=transport,
            source_ref_type=request.source_ref_type,
            source_ref_id=request.source_ref_id,
            correlation_id=request.correlation_id,
            record_count=request.record_count,
            payload_bytes=request.payload_bytes,
            request_payload_json=summary_payload,
        ),
        _send,
    )
    if receipt_res.is_err:
        return Result.fail(receipt_res.unwrap_err())

    receipt = receipt_res.unwrap()
    return Result.ok(
        WireOperationReceipt(
            vendor=vendor,
            external_id=receipt.external_ack_id or f"{vendor}:{request.batch_id}",
            accepted_at_utc=receipt.delivered_at_utc or ensure_aware_utc(clock),
            http_status_code=receipt.http_status_code or 202,
            delivery_ledger_id=receipt.delivery_ledger_id,
            response_payload=dict(receipt.response_payload_json or {}),
        )
    )


__all__ = [
    "execute_claim_check_rest_batch",
    "execute_idempotent_rest_post",
    "resolve_relative_endpoint",
]
