"""Shared utility and ledger-delivery helpers for remote disconnect command adapters."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Protocol

from connections import ConnectionSpec, JsonMessagePublisherPort
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryReceipt,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from energy.entities.models import (
    DeliverySourceRefType,
    DeviceCommand,
    DeviceCommandType,
)
from energy.workflows.gateways.ports.outbound import (
    HesCommandCancelResult,
    HesCommandDispatchResult,
    to_delivery_failure,
)
from http_client import HttpClientPort
from http_client.response_parsing import (
    build_http_status_failure,
    is_retryable_transport_error,
    is_success_http_status,
    try_parse_json_dict,
)
from seedwork import DomainError, JsonDict, Result


class HesConnectionTransportPort(Protocol):
    """Protocol-specific HES transport adapter (REST or Kafka) bound to a resolved ConnectionSpec."""

    async def dispatch_to_connection(
        self,
        *,
        connection: ConnectionSpec,
        batch_id: str,
        command: DeviceCommand,
        hes_vendor: str,
        hes_device_id: str,
        command_type: DeviceCommandType,
        correlation_id: str,
        expires_at_utc: datetime,
    ) -> Result[HesCommandDispatchResult, DomainError]: ...

    async def cancel_on_connection(
        self,
        *,
        connection: ConnectionSpec,
        batch_id: str,
        command: DeviceCommand,
        reason: str,
        correlation_id: str,
    ) -> Result[HesCommandCancelResult, DomainError]: ...


def utc_now() -> datetime:
    """Return current timezone-aware UTC timestamp."""
    return datetime.now(UTC)


def encode_json_bytes(payload: JsonDict) -> bytes:
    """Serialize a canonical JSON object deterministically as UTF-8 bytes."""
    return json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")


def sanitize_header_value(value: str, *, max_len: int = 128) -> str:
    """Strip non-printable ASCII characters and clamp length for HTTP headers."""
    cleaned = "".join(ch for ch in value if 32 <= ord(ch) < 127).strip()
    return cleaned[:max_len]


async def execute_http_ledger_delivery(
    *,
    http_client: HttpClientPort,
    delivery_executor: DeliveryExecutorPort,
    endpoint_url: str,
    headers: dict[str, str],
    idempotency_key: str,
    target_system: str,
    batch_id: str,
    record_count: int,
    payload_dict: JsonDict,
    payload_bytes: bytes,
    correlation_id: str,
    error_code_prefix: str,
    target_label: str,
    extract_ack: Callable[[JsonDict], str],
) -> Result[DeliveryReceipt, DomainError]:
    """Execute one idempotent HTTP POST delivery backed by DeliveryExecutorPort."""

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
            failure = build_http_status_failure(
                error_code_prefix=error_code_prefix,
                target_label=target_label,
                snapshot=snap,
                resp_json=resp_json,
            )
            return Result.fail(to_delivery_failure(failure))
        return Result.ok(
            DeliveryTransportOutcome(
                http_status_code=snap.status_code,
                external_ack_id=extract_ack(resp_json),
                response_payload_json=resp_json,
            )
        )

    return await delivery_executor.execute(
        DeliveryExecutionRequest(
            idempotency_key=idempotency_key,
            target_system=target_system,
            transport=DeliveryTransport.REST,
            source_ref_type=DeliverySourceRefType.DEVICE_COMMAND_BATCH,
            source_ref_id=batch_id,
            record_count=record_count,
            payload_bytes=payload_bytes,
            correlation_id=correlation_id,
            request_payload_json=payload_dict,
            payload_extension="json",
        ),
        _send,
    )


async def execute_kafka_ledger_delivery(
    *,
    kafka_publisher: JsonMessagePublisherPort,
    delivery_executor: DeliveryExecutorPort,
    connection: ConnectionSpec | None,
    topic: str,
    key: str,
    event_type: str,
    headers: dict[str, str],
    idempotency_key: str,
    target_system: str,
    batch_id: str,
    record_count: int,
    payload_dict: JsonDict,
    payload_bytes: bytes,
    correlation_id: str,
    fallback_ack_id: str,
) -> Result[DeliveryReceipt, DomainError]:
    """Execute one idempotent Kafka publish backed by DeliveryExecutorPort."""

    async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        pub_res = await kafka_publisher.publish_json(
            topic=topic,
            key=key,
            payload_bytes=payload_bytes,
            correlation_id=correlation_id,
            headers=headers,
            event_type=event_type,
            connection=connection,
        )
        if pub_res.is_err:
            err = pub_res.unwrap_err()
            return Result.fail(
                DeliveryTransportFailure(
                    error=err,
                    is_retryable=is_retryable_transport_error(err),
                )
            )
        msg_ack = pub_res.unwrap()
        return Result.ok(
            DeliveryTransportOutcome(
                external_ack_id=msg_ack or fallback_ack_id,
                response_payload_json={"topic": topic, "message_id": msg_ack},
            )
        )

    return await delivery_executor.execute(
        DeliveryExecutionRequest(
            idempotency_key=idempotency_key,
            target_system=target_system,
            transport=DeliveryTransport.KAFKA,
            source_ref_type=DeliverySourceRefType.DEVICE_COMMAND_BATCH,
            source_ref_id=batch_id,
            record_count=record_count,
            payload_bytes=payload_bytes,
            correlation_id=correlation_id,
            request_payload_json=payload_dict,
            payload_extension="json",
        ),
        _send,
    )
