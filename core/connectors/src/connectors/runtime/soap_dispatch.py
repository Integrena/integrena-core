"""Shared DRY idempotent SOAP/XML operation and Claim-Check batch dispatch helpers."""

from __future__ import annotations

import hashlib
import hmac
from collections.abc import Callable, Mapping
from datetime import datetime

from connectors.contracts import (
    WireBatchDispatchRequest,
    WireOperationReceipt,
    WireOperationRequest,
)
from connectors.runtime.context import to_delivery_failure, utc_now
from connectors.runtime.headers import ensure_aware_utc, merge_outbound_headers
from delivery_ledger.domain import (
    DeliveryExecutionRequest,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from delivery_ledger.ports import DeliveryExecutorPort
from http_client.ports import SoapClientPort, SoapElement
from http_client.response_parsing import (
    RESERVED_SOAP_CALLER_HEADER_NAMES,
    encode_inline_xml_safe_or_base64,
)
from http_client.soap import build_soap_envelope_bytes, inspect_soap_vendor_body
from security import scrub_xml_secrets
from seedwork import DomainError, JsonDict, Result, ValidationError
from storage.ports import ClaimCheckMode, ClaimCheckPort

_MAX_SOAP_PAYLOAD_DEPTH = 64


def payload_to_soap_elements(
    payload: Mapping[str, object],
    *,
    _depth: int = 0,
) -> Result[tuple[SoapElement, ...], DomainError]:
    """Convert a bounded-depth JSON mapping into strictly escaped ``SoapElement`` nodes."""
    if _depth > _MAX_SOAP_PAYLOAD_DEPTH:
        return Result.fail(
            ValidationError(
                code="SOAP_PAYLOAD_DEPTH_EXCEEDED",
                message=f"SOAP payload nesting exceeds maximum depth {_MAX_SOAP_PAYLOAD_DEPTH}.",
                remediation_hint="Flatten nested payload structures before invoking SOAP operations.",
            )
        )
    elements: list[SoapElement] = []
    for key, val in sorted(payload.items()):
        if val is None:
            continue
        if isinstance(val, dict):
            child_res = payload_to_soap_elements(val, _depth=_depth + 1)
            if child_res.is_err:
                return child_res
            elements.append(SoapElement(tag=str(key), children=child_res.unwrap()))
        elif isinstance(val, list):
            for item in val:
                if isinstance(item, dict):
                    item_res = payload_to_soap_elements(item, _depth=_depth + 1)
                    if item_res.is_err:
                        return item_res
                    elements.append(SoapElement(tag=str(key), children=item_res.unwrap()))
                elif item is not None:
                    elements.append(SoapElement(tag=str(key), text=str(item)))
        else:
            elements.append(SoapElement(tag=str(key), text=str(val)))
    return Result.ok(tuple(elements))


async def execute_idempotent_soap_operation(
    *,
    vendor: str,
    endpoint_url: str,
    service_namespace: str,
    soap_client: SoapClientPort,
    delivery_executor: DeliveryExecutorPort,
    request: WireOperationRequest,
    body_elements: tuple[SoapElement, ...],
    custom_headers: tuple[SoapElement, ...] = (),
    error_tag_names: frozenset[str] = frozenset({"error", "errorstring", "errorobject"}),
    ack_id_tag_names: tuple[str, ...] = ("transactionID", "requestID", "jobID", "objectID"),
    auth_headers: Mapping[str, str] | None = None,
    clock: Callable[[], datetime] = utc_now,
) -> Result[WireOperationReceipt, DomainError]:
    """Execute a canonical SOAP 1.1/1.2 operation wrapped in the Two-Phase Delivery Ledger."""
    hdr_res = merge_outbound_headers(
        base_headers={
            "Idempotency-Key": request.idempotency_key,
            "X-Correlation-Id": request.correlation_id,
        },
        auth_headers=auth_headers,
        untrusted_headers=request.extra_headers,
        extra_reserved_names=RESERVED_SOAP_CALLER_HEADER_NAMES,
    )
    if hdr_res.is_err:
        return Result.fail(hdr_res.unwrap_err())
    soap_headers = hdr_res.unwrap()

    envelope_res = build_soap_envelope_bytes(
        service_namespace=service_namespace,
        operation_name=request.operation_name,
        body_elements=body_elements,
        custom_headers=custom_headers,
        soap_version=soap_client.soap_version,
    )
    if envelope_res.is_err:
        return Result.fail(envelope_res.unwrap_err())
    canonical_xml_bytes = envelope_res.unwrap()

    async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        res = await soap_client.invoke_detailed(
            endpoint_url=endpoint_url,
            service_namespace=service_namespace,
            operation_name=request.operation_name,
            body_elements=body_elements,
            custom_headers=custom_headers,
            soap_action=f"{service_namespace}/{request.operation_name}",
            extra_headers=soap_headers,
        )
        if res.is_err:
            return Result.fail(to_delivery_failure(res.unwrap_err()))
        soap_resp = res.unwrap()
        scrubbed_body = scrub_xml_secrets(soap_resp.body_xml)
        ack_res = inspect_soap_vendor_body(
            soap_resp.body_xml,
            error_tag_names=error_tag_names,
            ack_id_tag_names=ack_id_tag_names,
            vendor_error_code=f"CONNECTOR_{vendor.upper()}_SOAP_ERROR",
            fallback_ack_id=f"{vendor}:{request.source_ref_id}",
        )
        if ack_res.is_err:
            return Result.fail(to_delivery_failure(ack_res.unwrap_err()))
        return Result.ok(
            DeliveryTransportOutcome(
                http_status_code=soap_resp.status_code,
                external_ack_id=ack_res.unwrap(),
                response_payload_json={"soap_body_preview": scrubbed_body[:512]},
            )
        )

    receipt_res = await delivery_executor.execute(
        DeliveryExecutionRequest(
            idempotency_key=request.idempotency_key,
            target_system=vendor,
            transport=DeliveryTransport.SOAP,
            source_ref_type=request.source_ref_type,
            source_ref_id=request.source_ref_id,
            correlation_id=request.correlation_id,
            record_count=request.record_count,
            payload_bytes=canonical_xml_bytes,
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
            http_status_code=receipt.http_status_code or 200,
            delivery_ledger_id=receipt.delivery_ledger_id,
            response_payload=dict(receipt.response_payload_json or {}),
        )
    )


async def execute_claim_check_soap_batch(
    *,
    vendor: str,
    endpoint_url: str,
    service_namespace: str,
    operation_name: str,
    soap_client: SoapClientPort,
    claim_check_router: ClaimCheckPort,
    delivery_executor: DeliveryExecutorPort,
    request: WireBatchDispatchRequest,
    auth_headers: Mapping[str, str] | None = None,
    error_tag_names: frozenset[str] = frozenset({"error", "errors", "faultmessage"}),
    ack_id_tag_names: tuple[str, ...] = ("ImportJobId", "JobId", "TransactionId", "CorrelationId"),
    clock: Callable[[], datetime] = utc_now,
) -> Result[WireOperationReceipt, DomainError]:
    """Deliver a verified binary batch via inline SOAP XML or Object-Storage Claim-Check."""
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
            "Idempotency-Key": request.idempotency_key,
            "X-Correlation-Id": request.correlation_id,
        },
        auth_headers=auth_headers,
        untrusted_headers=request.extra_headers,
        extra_reserved_names=RESERVED_SOAP_CALLER_HEADER_NAMES,
    )
    if hdr_res.is_err:
        return Result.fail(hdr_res.unwrap_err())
    soap_headers = hdr_res.unwrap()

    is_claim_check = len(request.payload_bytes) > claim_check_router.threshold_bytes
    transport = DeliveryTransport.OBJECT_CLAIM_CHECK if is_claim_check else DeliveryTransport.SOAP
    idem_suffix = hashlib.sha256(request.idempotency_key.encode("utf-8")).hexdigest()[:12]
    summary_payload: JsonDict = {
        "batch_id": request.batch_id,
        "format": request.format_name,
        "record_count": request.record_count,
        "payload_sha256": expected_sha,
        "delivery_mode": "CLAIM_CHECK" if is_claim_check else "INLINE",
    }

    async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        body_nodes: list[SoapElement] = [
            SoapElement(tag="BatchId", text=request.batch_id),
            SoapElement(tag="CorrelationId", text=request.correlation_id),
            SoapElement(tag="Format", text=request.format_name),
            SoapElement(tag="RecordCount", text=str(request.record_count)),
            SoapElement(tag="PayloadSha256", text=expected_sha),
        ]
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
                body_nodes.append(
                    SoapElement(tag="ClaimCheckUri", text=claim.claim_check_uri or "")
                )
            else:
                encoded, encoding = encode_inline_xml_safe_or_base64(request.payload_bytes)
                body_nodes.append(SoapElement(tag="PayloadEncoding", text=encoding))
                body_nodes.append(SoapElement(tag="InlinePayload", text=encoded))
        else:
            encoded, encoding = encode_inline_xml_safe_or_base64(request.payload_bytes)
            body_nodes.append(SoapElement(tag="PayloadEncoding", text=encoding))
            body_nodes.append(SoapElement(tag="InlinePayload", text=encoded))

        res = await soap_client.invoke_detailed(
            endpoint_url=endpoint_url,
            service_namespace=service_namespace,
            operation_name=operation_name,
            body_elements=tuple(body_nodes),
            soap_action=f"{service_namespace}/{operation_name}",
            extra_headers=soap_headers,
        )
        if res.is_err:
            return Result.fail(to_delivery_failure(res.unwrap_err()))
        soap_resp = res.unwrap()
        scrubbed = scrub_xml_secrets(soap_resp.body_xml)
        ack_res = inspect_soap_vendor_body(
            soap_resp.body_xml,
            error_tag_names=error_tag_names,
            ack_id_tag_names=ack_id_tag_names,
            vendor_error_code=f"CONNECTOR_{vendor.upper()}_SOAP_ERROR",
            fallback_ack_id=f"{vendor}:{request.batch_id}",
        )
        if ack_res.is_err:
            return Result.fail(to_delivery_failure(ack_res.unwrap_err()))
        return Result.ok(
            DeliveryTransportOutcome(
                http_status_code=soap_resp.status_code,
                external_ack_id=ack_res.unwrap(),
                response_payload_json={"soap_body_preview": scrubbed[:512]},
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
            http_status_code=receipt.http_status_code or 200,
            delivery_ledger_id=receipt.delivery_ledger_id,
            response_payload=dict(receipt.response_payload_json or {}),
        )
    )


__all__ = [
    "execute_claim_check_soap_batch",
    "execute_idempotent_soap_operation",
    "payload_to_soap_elements",
]
