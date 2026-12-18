"""Shared DRY REST execution helper for outbound Head-End System connectors."""

from __future__ import annotations

import json
from datetime import UTC, datetime

from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from energy.entities.models import DeliverySourceRefType
from energy.workflows.gateways.ports.outbound import HesDispatchAck, to_delivery_failure
from http_client import HttpClientPort
from http_client.response_parsing import (
    build_http_status_failure,
    extract_ack_id,
    is_retryable_transport_error,
    is_success_http_status,
    try_parse_json_dict,
    validate_reserved_headers,
)
from seedwork import DomainError, JsonDict, Result


async def execute_rest_hes_dispatch(
    *,
    vendor_key: str,
    endpoint_url: str,
    http_client: HttpClientPort,
    delivery_executor: DeliveryExecutorPort,
    idempotency_key: str,
    source_ref_type: DeliverySourceRefType,
    source_ref_id: str,
    correlation_id: str,
    record_count: int,
    payload: JsonDict,
    extra_headers: dict[str, str] | None = None,
) -> Result[HesDispatchAck, DomainError]:
    """Execute an idempotent REST POST against a vendor HES via DeliveryExecutorPort."""
    if extra_headers:
        hdr_err = validate_reserved_headers(extra_headers.items())
        if hdr_err is not None:
            return Result.fail(hdr_err)

    payload_bytes = json.dumps(payload, sort_keys=True).encode("utf-8")
    headers: dict[str, str] = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "X-Correlation-Id": correlation_id,
        "Idempotency-Key": idempotency_key,
    }
    if extra_headers:
        headers.update(extra_headers)

    async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        resp_res = await http_client.request(
            "POST",
            endpoint_url,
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
                to_delivery_failure(
                    build_http_status_failure(
                        error_code_prefix=f"HES_{vendor_key.upper()}",
                        target_label=f"{vendor_key} HES",
                        snapshot=snap,
                        resp_json=resp_json,
                    )
                )
            )
        ack_id = extract_ack_id(resp_json, fallback=f"{vendor_key}:{source_ref_id}")
        return Result.ok(
            DeliveryTransportOutcome(
                http_status_code=snap.status_code,
                external_ack_id=ack_id,
                response_payload_json=resp_json,
            )
        )

    receipt_res = await delivery_executor.execute(
        DeliveryExecutionRequest(
            idempotency_key=idempotency_key,
            target_system=vendor_key,
            transport=DeliveryTransport.REST,
            source_ref_type=source_ref_type,
            source_ref_id=source_ref_id,
            correlation_id=correlation_id,
            record_count=record_count,
            payload_bytes=payload_bytes,
            request_payload_json=payload,
        ),
        _send,
    )
    if receipt_res.is_err:
        return Result.fail(receipt_res.unwrap_err())

    receipt = receipt_res.unwrap()
    return Result.ok(
        HesDispatchAck(
            vendor_key=vendor_key,
            external_request_id=receipt.external_ack_id or f"{vendor_key}:{source_ref_id}",
            accepted_at_utc=receipt.delivered_at_utc or datetime.now(UTC),
            http_status_code=receipt.http_status_code or 202,
            delivery_ledger_id=receipt.delivery_ledger_id,
            was_idempotent_replay=receipt.was_idempotent_replay,
        )
    )
