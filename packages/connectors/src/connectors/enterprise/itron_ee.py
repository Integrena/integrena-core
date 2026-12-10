"""Outbound Itron Enterprise Edition (IEE) MDM egress adapter (SOAP + Claim-Check + Ledger)."""

from __future__ import annotations

import hashlib

from canonical import (
    DeliverySourceRefType,
    DeliveryTransport,
    TargetSystem,
)
from connectors.ports.outbound import (
    BatchDeliveryMetadata,
    ClaimCheckMode,
    ClaimCheckPort,
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryReceipt,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
    SoapClientPort,
)
from connectors.transports.response_parsing import (
    RESERVED_SOAP_CALLER_HEADER_NAMES,
    encode_inline_xml_safe_or_base64,
    validate_endpoint_url_format,
    validate_reserved_headers,
)
from connectors.transports.soap_mtls import inspect_soap_vendor_body
from security import scrub_xml_secrets
from seedwork import DomainError, JsonDict, Result, ValidationError

_IEE_IMPORT_NS = "http://www.itron.com/mdm/readingimport/2008/04"
_IEE_ERROR_TAGS: frozenset[str] = frozenset(
    {"error", "errors", "faultmessage", "errorobject", "errorstring"}
)
_IEE_ACK_TAGS: tuple[str, ...] = ("ImportJobId", "JobId", "TransactionId", "CorrelationId")


class ItronEeMdmEgressAdapter:
    """Delivers canonical Silver batches to Itron Enterprise Edition via SOAP + Claim-Check."""

    def __init__(
        self,
        *,
        endpoint_url: str,
        soap_client: SoapClientPort,
        claim_check_router: ClaimCheckPort,
        delivery_executor: DeliveryExecutorPort,
    ) -> None:
        self._endpoint_url = validate_endpoint_url_format(endpoint_url, field_name="endpoint_url")
        self._soap = soap_client
        self._claim_check = claim_check_router
        self._delivery = delivery_executor

    @property
    def target_system(self) -> str:
        return TargetSystem.ITRON_EE.value

    async def deliver_silver_batch(
        self,
        *,
        payload_bytes: bytes,
        idempotency_key: str,
        metadata: BatchDeliveryMetadata,
    ) -> Result[DeliveryReceipt, DomainError]:
        actual_sha = hashlib.sha256(payload_bytes).hexdigest()
        expected_sha = metadata.payload_sha256.strip().lower()
        if actual_sha != expected_sha:
            return Result.fail(
                ValidationError(
                    code="BATCH_PAYLOAD_DIGEST_MISMATCH",
                    message=(
                        f"Silver batch '{metadata.batch_id}' payload SHA-256 ({actual_sha}) "
                        f"does not match metadata.payload_sha256 ({expected_sha})."
                    ),
                    remediation_hint="Recompute BatchDeliveryMetadata.payload_sha256 over the exact payload bytes.",
                )
            )

        hdr_err = validate_reserved_headers(
            metadata.extra_headers,
            reserved_names=RESERVED_SOAP_CALLER_HEADER_NAMES,
        )
        if hdr_err is not None:
            return Result.fail(hdr_err)

        is_claim_check = len(payload_bytes) > self._claim_check.threshold_bytes
        transport = (
            DeliveryTransport.OBJECT_CLAIM_CHECK if is_claim_check else DeliveryTransport.SOAP
        )
        idem_suffix = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()[:12]

        soap_headers: dict[str, str] = {
            "Idempotency-Key": idempotency_key,
        }
        if metadata.correlation_id:
            soap_headers["X-Correlation-Id"] = metadata.correlation_id
        for key, value in metadata.extra_headers:
            soap_headers[key] = value

        phase1_summary: JsonDict = {
            "operation": "ImportReadings",
            "batchId": metadata.batch_id,
            "correlationId": metadata.correlation_id or metadata.batch_id,
            "recordCount": metadata.record_count,
            "payloadSha256": actual_sha,
            "deliveryMode": (
                ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK.value
                if is_claim_check
                else ClaimCheckMode.INLINE.value
            ),
        }

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            routed_res = await self._claim_check.route(
                stream_name="itron_ee",
                payload_bytes=payload_bytes,
                extension="xml",
                content_type="application/xml",
                batch_id=f"{metadata.batch_id}_{idem_suffix}",
            )
            if routed_res.is_err:
                routed_err = routed_res.unwrap_err()
                return Result.fail(
                    DeliveryTransportFailure(
                        error=routed_err, is_retryable=bool(routed_err.retryable)
                    )
                )
            envelope = routed_res.unwrap()

            fields: dict[str, str] = {
                "BatchId": metadata.batch_id,
                "CorrelationId": metadata.correlation_id or metadata.batch_id,
                "RecordCount": str(metadata.record_count),
                "PayloadSha256": envelope.payload_sha256,
                "DeliveryMode": envelope.mode.value,
            }
            if envelope.claim_check_uri:
                fields["ClaimCheckUri"] = envelope.claim_check_uri
            elif envelope.inline_bytes is not None:
                encoded_text, encoding = encode_inline_xml_safe_or_base64(envelope.inline_bytes)
                fields["PayloadContent"] = encoded_text
                fields["PayloadEncoding"] = encoding

            res = await self._soap.invoke_detailed(
                endpoint_url=self._endpoint_url,
                service_namespace=_IEE_IMPORT_NS,
                operation_name="ImportReadings",
                body_fields=fields,
                soap_action=f"{_IEE_IMPORT_NS}/ImportReadings",
                extra_headers=soap_headers,
            )
            if res.is_err:
                fail = res.unwrap_err()
                return Result.fail(
                    DeliveryTransportFailure(
                        error=fail.error,
                        http_status_code=fail.http_status_code,
                        response_payload_json=fail.response_payload_json,
                        is_retryable=fail.is_retryable,
                        retry_after_seconds=fail.retry_after_seconds,
                        outbound_payload_uri=envelope.claim_check_uri,
                    )
                )

            soap_resp = res.unwrap()
            scrubbed_body = scrub_xml_secrets(soap_resp.body_xml)
            ack_res = inspect_soap_vendor_body(
                soap_resp.body_xml,
                error_tag_names=_IEE_ERROR_TAGS,
                ack_id_tag_names=_IEE_ACK_TAGS,
                vendor_error_code="ITRON_EE_SOAP_ERROR",
                fallback_ack_id=f"iee:{metadata.batch_id}",
            )
            if ack_res.is_err:
                return Result.fail(
                    DeliveryTransportFailure(
                        error=ack_res.unwrap_err(),
                        http_status_code=soap_resp.status_code,
                        response_payload_json={"soap_body_xml": scrubbed_body},
                        is_retryable=False,
                        outbound_payload_uri=envelope.claim_check_uri,
                    )
                )
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=soap_resp.status_code,
                    external_ack_id=ack_res.unwrap(),
                    response_payload_json={"soap_body_xml": scrubbed_body},
                    outbound_payload_uri=envelope.claim_check_uri,
                )
            )

        return await self._delivery.execute(
            DeliveryExecutionRequest(
                idempotency_key=idempotency_key,
                target_system=self.target_system,
                transport=transport,
                source_ref_type=DeliverySourceRefType.BATCH,
                source_ref_id=metadata.batch_id,
                correlation_id=metadata.correlation_id,
                record_count=metadata.record_count,
                payload_bytes=payload_bytes,
                request_payload_json=phase1_summary,
                outbound_payload_uri=None,
                payload_extension="json",
            ),
            _send,
        )
