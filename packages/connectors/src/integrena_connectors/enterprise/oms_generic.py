"""Low-latency Outage Management System (OMS) HTTP publisher with Two-Phase Ledger."""

from __future__ import annotations

import hashlib
import json

from integrena_canonical import (
    DeliverySourceRefType,
    DeliveryTransport,
    DomainError,
    JsonDict,
    JsonValue,
    OutageRecord,
    Result,
    TargetSystem,
)
from integrena_connectors.ports.outbound import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
    HttpClientPort,
    OutageAlertReceipt,
)
from integrena_connectors.transports.response_parsing import (
    build_http_status_failure,
    extract_ack_id,
    is_retryable_transport_error,
    is_success_http_status,
    try_parse_json_dict,
    validate_endpoint_url_format,
)


class OmsHttpPublisher:
    """Publishes real-time single-meter or feeder-grouped outage alerts to utility OMS/ADMS."""

    def __init__(
        self,
        *,
        endpoint_url: str,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
    ) -> None:
        self._endpoint_url = validate_endpoint_url_format(endpoint_url, field_name="endpoint_url")
        self._http = http_client
        self._delivery = delivery_executor

    @property
    def target_system(self) -> str:
        return TargetSystem.OMS.value

    async def publish_outages(
        self,
        outages: tuple[OutageRecord, ...],
        *,
        idempotency_key: str,
        correlation_id: str | None = None,
        cluster_ref_id: str | None = None,
    ) -> Result[OutageAlertReceipt, DomainError]:
        if not outages:
            return Result.fail(
                DomainError(
                    code="EMPTY_OUTAGE_BATCH",
                    message="Cannot publish an empty outage tuple to OMS.",
                    remediation_hint="Provide at least one OutageRecord.",
                )
            )
        if len(outages) == 1:
            source_ref_type = DeliverySourceRefType.OUTAGE
            source_ref_id = outages[0].id
        else:
            source_ref_type = DeliverySourceRefType.OUTAGE_CLUSTER
            cleaned_cluster = cluster_ref_id.strip() if cluster_ref_id else ""
            if cleaned_cluster:
                source_ref_id = cleaned_cluster
            else:
                member_digest = hashlib.sha256(
                    ",".join(sorted(o.id for o in outages)).encode("utf-8")
                ).hexdigest()[:12]
                source_ref_id = f"cluster:{outages[0].feeder_id or outages[0].id}:{len(outages)}:{member_digest}"

        events_list: list[JsonValue] = [
            {
                "outageId": o.id,
                "externalOutageId": o.external_outage_id,
                "meterSerial": o.meter_serial,
                "servicePointId": o.service_point_id,
                "transformerId": o.transformer_id,
                "feederId": o.feeder_id,
                "hesVendor": o.hes_vendor,
                "severity": o.severity.value,
                "status": o.status.value,
                "detectedAtUtc": o.detected_at_utc.isoformat(),
            }
            for o in outages
        ]
        payload: JsonDict = {
            "correlationId": correlation_id,
            "clusterRefId": source_ref_id if len(outages) > 1 else None,
            "count": len(outages),
            "outages": events_list,
        }
        payload_bytes = json.dumps(payload, sort_keys=True).encode("utf-8")
        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Idempotency-Key": idempotency_key,
        }
        if correlation_id:
            headers["X-Correlation-Id"] = correlation_id

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            resp_res = await self._http.request(
                "POST",
                self._endpoint_url,
                headers=headers,
                content=payload_bytes,
            )
            if resp_res.is_err:
                err = resp_res.unwrap_err()
                return Result.fail(
                    DeliveryTransportFailure(
                        error=err,
                        is_retryable=is_retryable_transport_error(err),
                    )
                )
            snap = resp_res.unwrap()
            resp_json = try_parse_json_dict(snap.body_bytes)
            if not is_success_http_status(snap.status_code):
                return Result.fail(
                    build_http_status_failure(
                        error_code_prefix="OMS",
                        target_label="OMS",
                        snapshot=snap,
                        resp_json=resp_json,
                    )
                )
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=snap.status_code,
                    external_ack_id=extract_ack_id(resp_json, fallback=f"oms:{source_ref_id}"),
                    response_payload_json=resp_json,
                )
            )

        receipt_res = await self._delivery.execute(
            DeliveryExecutionRequest(
                idempotency_key=idempotency_key,
                target_system=self.target_system,
                transport=DeliveryTransport.REST,
                source_ref_type=source_ref_type,
                source_ref_id=source_ref_id,
                correlation_id=correlation_id,
                record_count=len(outages),
                payload_bytes=payload_bytes,
                request_payload_json=payload,
            ),
            _send,
        )
        if receipt_res.is_err:
            return Result.fail(receipt_res.unwrap_err())
        receipt = receipt_res.unwrap()
        return Result.ok(
            OutageAlertReceipt(
                delivery_ledger_id=receipt.delivery_ledger_id,
                idempotency_key=receipt.idempotency_key,
                target_system=self.target_system,
                published_count=len(outages),
                external_ack_id=receipt.external_ack_id,
                was_idempotent_replay=receipt.was_idempotent_replay,
            )
        )
