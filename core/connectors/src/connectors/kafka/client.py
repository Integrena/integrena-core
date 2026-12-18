"""Stateless Kafka / Redpanda connector client delegating to JsonMessagePublisherPort."""

from __future__ import annotations

import hashlib
import hmac
import json
import re

from connectors.contracts import (
    ConnectorClientPort,
    WireBatchDispatchRequest,
    WireEntityPage,
    WireOperationReceipt,
    WireOperationRequest,
)
from connectors.runtime.context import ConnectorClientBuildContext, to_delivery_failure
from connectors.runtime.headers import ensure_aware_utc, merge_outbound_headers
from delivery_ledger.domain import (
    DeliveryExecutionRequest,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from seedwork import DomainError, Result, ValidationError

_KAFKA_TOPIC_RE = re.compile(r"^[A-Za-z0-9._-]{1,249}$")


def _validate_kafka_topic(raw_topic: str) -> Result[str, DomainError]:
    clean = raw_topic.strip().lstrip("/")
    if not clean or clean in (".", "..") or _KAFKA_TOPIC_RE.fullmatch(clean) is None:
        return Result.fail(
            ValidationError(
                code="INVALID_KAFKA_TOPIC",
                message=f"Invalid Kafka topic '{raw_topic}'.",
                remediation_hint=(
                    "Kafka topics must match ^[A-Za-z0-9._-]{1,249}$ and cannot be '.' or '..'."
                ),
            )
        )
    return Result.ok(clean)


class KafkaConnectorClient:
    """Outbound Kafka/Redpanda publisher client implementing ``ConnectorClientPort``."""

    def __init__(self, *, ctx: ConnectorClientBuildContext) -> None:
        self._ctx = ctx

    @property
    def vendor(self) -> str:
        return "kafka"

    async def check_connection(self) -> Result[str, DomainError]:
        if self._ctx.message_publisher is None:
            return Result.fail(
                ValidationError(
                    code="KAFKA_PUBLISHER_UNAVAILABLE",
                    message="JsonMessagePublisherPort is not wired for Kafka connector.",
                    remediation_hint="Inject JsonMessagePublisherPort into ConnectorClientRegistry.",
                )
            )
        return Result.ok(f"KAFKA READY ({self._ctx.connection.endpoint_url})")

    async def fetch_entity_page(
        self,
        entity_name: str,
        *,
        cursor: str | None = None,
        page_size: int = 100,
    ) -> Result[WireEntityPage, DomainError]:
        _ = (entity_name, cursor, page_size)
        return Result.fail(
            ValidationError(
                code="KAFKA_PULL_UNSUPPORTED",
                message="Kafka connector is stream-based and does not support pull entity pagination.",
                remediation_hint="Consume Kafka topics via StreamTriggerSpec instead.",
            )
        )

    async def execute_operation(
        self, request: WireOperationRequest
    ) -> Result[WireOperationReceipt, DomainError]:
        publisher = self._ctx.message_publisher
        if publisher is None:
            return Result.fail(
                ValidationError(
                    code="KAFKA_PUBLISHER_UNAVAILABLE",
                    message="JsonMessagePublisherPort is required to publish Kafka messages.",
                    remediation_hint="Inject JsonMessagePublisherPort into ConnectorClientRegistry.",
                )
            )
        topic_res = _validate_kafka_topic(request.endpoint_path or request.operation_name)
        if topic_res.is_err:
            return Result.fail(topic_res.unwrap_err())
        topic = topic_res.unwrap()

        headers_res = merge_outbound_headers(
            base_headers={"idempotency_key": request.idempotency_key},
            untrusted_headers=request.extra_headers,
            extra_reserved_names=frozenset({"idempotency_key", "payload_sha256"}),
        )
        if headers_res.is_err:
            return Result.fail(headers_res.unwrap_err())
        headers = headers_res.unwrap()

        payload_bytes = json.dumps(request.payload, sort_keys=True).encode("utf-8")

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            pub_res = await publisher.publish_json(
                topic=topic,
                key=request.source_ref_id,
                payload_bytes=payload_bytes,
                correlation_id=request.correlation_id,
                headers=headers,
                event_type=request.operation_name,
                connection=self._ctx.connection,
            )
            if pub_res.is_err:
                return Result.fail(to_delivery_failure(pub_res.unwrap_err()))
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=202,
                    external_ack_id=pub_res.unwrap(),
                    response_payload_json={"topic": topic},
                )
            )

        receipt_res = await self._ctx.delivery_executor.execute(
            DeliveryExecutionRequest(
                idempotency_key=request.idempotency_key,
                target_system=self.vendor,
                transport=DeliveryTransport.KAFKA,
                source_ref_type=request.source_ref_type,
                source_ref_id=request.source_ref_id,
                correlation_id=request.correlation_id,
                record_count=request.record_count,
                payload_bytes=payload_bytes,
                request_payload_json=dict(request.payload),
            ),
            _send,
        )
        if receipt_res.is_err:
            return Result.fail(receipt_res.unwrap_err())
        receipt = receipt_res.unwrap()
        return Result.ok(
            WireOperationReceipt(
                vendor=self.vendor,
                external_id=receipt.external_ack_id or f"{self.vendor}:{request.source_ref_id}",
                accepted_at_utc=receipt.delivered_at_utc or ensure_aware_utc(self._ctx.clock),
                http_status_code=receipt.http_status_code or 202,
                delivery_ledger_id=receipt.delivery_ledger_id,
                response_payload=dict(receipt.response_payload_json or {}),
            )
        )

    async def deliver_batch(
        self, request: WireBatchDispatchRequest
    ) -> Result[WireOperationReceipt, DomainError]:
        publisher = self._ctx.message_publisher
        if publisher is None:
            return Result.fail(
                ValidationError(
                    code="KAFKA_PUBLISHER_UNAVAILABLE",
                    message="JsonMessagePublisherPort is required to publish Kafka batches.",
                    remediation_hint="Inject JsonMessagePublisherPort into ConnectorClientRegistry.",
                )
            )
        actual_sha = hashlib.sha256(request.payload_bytes).hexdigest()
        if not hmac.compare_digest(actual_sha, request.payload_sha256.strip().lower()):
            return Result.fail(
                ValidationError(
                    code="BATCH_PAYLOAD_DIGEST_MISMATCH",
                    message=f"Batch '{request.batch_id}' SHA-256 digest mismatch.",
                    remediation_hint="Recompute payload_sha256 over the exact payload bytes.",
                )
            )
        topic_res = _validate_kafka_topic(str(request.metadata.get("topic", "")))
        if topic_res.is_err:
            return Result.fail(topic_res.unwrap_err())
        topic = topic_res.unwrap()

        headers_res = merge_outbound_headers(
            base_headers={
                "idempotency_key": request.idempotency_key,
                "payload_sha256": actual_sha,
            },
            untrusted_headers=request.extra_headers,
            extra_reserved_names=frozenset({"idempotency_key", "payload_sha256"}),
        )
        if headers_res.is_err:
            return Result.fail(headers_res.unwrap_err())
        headers = headers_res.unwrap()

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            pub_res = await publisher.publish_json(
                topic=topic,
                key=request.batch_id,
                payload_bytes=request.payload_bytes,
                correlation_id=request.correlation_id,
                headers=headers,
                event_type=request.source_ref_type,
                connection=self._ctx.connection,
            )
            if pub_res.is_err:
                return Result.fail(to_delivery_failure(pub_res.unwrap_err()))
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=202,
                    external_ack_id=pub_res.unwrap(),
                    response_payload_json={"topic": topic, "batch_id": request.batch_id},
                )
            )

        receipt_res = await self._ctx.delivery_executor.execute(
            DeliveryExecutionRequest(
                idempotency_key=request.idempotency_key,
                target_system=self.vendor,
                transport=DeliveryTransport.KAFKA,
                source_ref_type=request.source_ref_type,
                source_ref_id=request.source_ref_id,
                correlation_id=request.correlation_id,
                record_count=request.record_count,
                payload_bytes=request.payload_bytes,
                request_payload_json={"topic": topic, "batch_id": request.batch_id},
            ),
            _send,
        )
        if receipt_res.is_err:
            return Result.fail(receipt_res.unwrap_err())
        receipt = receipt_res.unwrap()
        return Result.ok(
            WireOperationReceipt(
                vendor=self.vendor,
                external_id=receipt.external_ack_id or f"{self.vendor}:{request.batch_id}",
                accepted_at_utc=receipt.delivered_at_utc or ensure_aware_utc(self._ctx.clock),
                http_status_code=receipt.http_status_code or 202,
                delivery_ledger_id=receipt.delivery_ledger_id,
                response_payload=dict(receipt.response_payload_json or {}),
            )
        )


def build_client(ctx: ConnectorClientBuildContext) -> Result[ConnectorClientPort, DomainError]:
    """Factory referenced by ``connectors.kafka.manifest``."""
    return Result.ok(KafkaConnectorClient(ctx=ctx))


__all__ = ["KafkaConnectorClient", "build_client"]
