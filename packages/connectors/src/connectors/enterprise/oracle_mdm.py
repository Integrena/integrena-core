"""Outbound Oracle MDM Silver batch egress adapter (Claim-Check + REST + Two-Phase Ledger)."""

from __future__ import annotations

import hashlib
import json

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
    HttpClientPort,
)
from connectors.transports.response_parsing import (
    build_http_status_failure,
    encode_inline_utf8_or_base64,
    extract_ack_id,
    is_retryable_transport_error,
    is_success_http_status,
    try_parse_json_dict,
    validate_endpoint_url_format,
    validate_reserved_headers,
)
from seedwork import DomainError, JsonDict, Result, ValidationError


class OracleMdmEgressAdapter:
    """Delivers canonical Silver batches to Oracle Utilities MDM via inline REST or Claim-Check."""

    def __init__(
        self,
        *,
        endpoint_url: str,
        http_client: HttpClientPort,
        claim_check_router: ClaimCheckPort,
        delivery_executor: DeliveryExecutorPort,
    ) -> None:
        self._endpoint_url = validate_endpoint_url_format(endpoint_url, field_name="endpoint_url")
        self._http = http_client
        self._claim_check = claim_check_router
        self._delivery = delivery_executor

    @property
    def target_system(self) -> str:
        return TargetSystem.ORACLE_MDM.value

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

        hdr_err = validate_reserved_headers(metadata.extra_headers)
        if hdr_err is not None:
            return Result.fail(hdr_err)

        is_claim_check = len(payload_bytes) > self._claim_check.threshold_bytes
        transport = (
            DeliveryTransport.OBJECT_CLAIM_CHECK if is_claim_check else DeliveryTransport.REST
        )
        idem_suffix = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()[:12]

        phase1_summary: JsonDict = {
            "batchId": metadata.batch_id,
            "correlationId": metadata.correlation_id,
            "hesVendor": metadata.hes_vendor,
            "recordCount": metadata.record_count,
            "payloadSha256": actual_sha,
            "deliveryMode": (
                ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK.value
                if is_claim_check
                else ClaimCheckMode.INLINE.value
            ),
            "silverUri": metadata.silver_uri,
        }

        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Idempotency-Key": idempotency_key,
        }
        if metadata.correlation_id:
            headers["X-Correlation-Id"] = metadata.correlation_id
        for key, value in metadata.extra_headers:
            headers[key] = value

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            routed_res = await self._claim_check.route(
                stream_name="oracle_mdm",
                payload_bytes=payload_bytes,
                extension="json",
                content_type="application/json",
                batch_id=f"{metadata.batch_id}_{idem_suffix}",
                metadata={"hes_vendor": metadata.hes_vendor, "record_count": metadata.record_count},
            )
            if routed_res.is_err:
                routed_err = routed_res.unwrap_err()
                return Result.fail(
                    DeliveryTransportFailure(
                        error=routed_err, is_retryable=bool(routed_err.retryable)
                    )
                )
            envelope = routed_res.unwrap()

            wire_body: JsonDict = {
                "batchId": metadata.batch_id,
                "correlationId": metadata.correlation_id,
                "hesVendor": metadata.hes_vendor,
                "recordCount": metadata.record_count,
                "payloadSha256": envelope.payload_sha256,
                "deliveryMode": envelope.mode.value,
                "claimCheckUri": envelope.claim_check_uri,
            }
            if envelope.mode is ClaimCheckMode.INLINE and envelope.inline_bytes is not None:
                encoded_text, encoding = encode_inline_utf8_or_base64(envelope.inline_bytes)
                wire_body["payloadText"] = encoded_text
                wire_body["payloadEncoding"] = encoding

            wire_bytes = json.dumps(wire_body, sort_keys=True).encode("utf-8")
            resp_res = await self._http.request(
                "POST",
                self._endpoint_url,
                headers=headers,
                content=wire_bytes,
            )
            if resp_res.is_err:
                err = resp_res.unwrap_err()
                return Result.fail(
                    DeliveryTransportFailure(
                        error=err,
                        is_retryable=is_retryable_transport_error(err),
                        outbound_payload_uri=envelope.claim_check_uri,
                    )
                )
            snap = resp_res.unwrap()
            resp_json = try_parse_json_dict(snap.body_bytes)
            if not is_success_http_status(snap.status_code):
                failure = build_http_status_failure(
                    error_code_prefix="ORACLE_MDM",
                    target_label="Oracle MDM",
                    snapshot=snap,
                    resp_json=resp_json,
                )
                return Result.fail(
                    DeliveryTransportFailure(
                        error=failure.error,
                        http_status_code=failure.http_status_code,
                        response_payload_json=failure.response_payload_json,
                        is_retryable=failure.is_retryable,
                        retry_after_seconds=failure.retry_after_seconds,
                        outbound_payload_uri=envelope.claim_check_uri,
                    )
                )
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=snap.status_code,
                    external_ack_id=extract_ack_id(resp_json, fallback=f"mdm:{metadata.batch_id}"),
                    response_payload_json=resp_json,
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
            ),
            _send,
        )
