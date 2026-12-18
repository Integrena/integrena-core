"""Deterministic partitioned in-memory Pub/Sub broker with full KafkaBatchConsumer parity."""

from __future__ import annotations

import asyncio
import hashlib
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from types import MappingProxyType

import structlog

from pubsub.domain import (
    BrokerScheme,
    ConsumerVerdict,
    PublishReceipt,
    PubSubEnvelope,
    ReceivedMessage,
    build_dlq_envelope,
)
from pubsub.ports import (
    BatchConsumerPort,
    BatchMessageHandler,
    MessagePublisherPort,
    SchemaValidatorPort,
)
from pubsub.registry import parse_broker_uri
from pubsub.topics import dlq_topic_for
from security import scrub_string_value
from seedwork import DomainError, InternalError, Result, TransientError, ValidationError

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class _InMemoryPartitionRecord:
    """Internal non-optional partition/offset coordinate paired with a ReceivedMessage."""

    partition: int
    offset: int
    message: ReceivedMessage


class InMemoryEventBus:
    """Partitioned in-memory multi-topic event log with fair round-robin partition reads."""

    def __init__(self, *, num_partitions: int = 8) -> None:
        if isinstance(num_partitions, bool) or num_partitions <= 0:
            raise ValueError("num_partitions must be positive")
        self._num_partitions = num_partitions
        self._topics: dict[str, dict[int, list[_InMemoryPartitionRecord]]] = defaultdict(
            lambda: defaultdict(list)
        )
        self._committed_offsets: dict[tuple[str, str, int], int] = defaultdict(int)
        self._rr_counter = 0
        self._read_rotation: dict[tuple[str, str], int] = defaultdict(int)

    @property
    def num_partitions(self) -> int:
        return self._num_partitions

    def _select_partition(self, partition_key: str | None) -> int:
        if partition_key is None:
            part = self._rr_counter % self._num_partitions
            self._rr_counter += 1
            return part
        digest = hashlib.sha256(partition_key.encode("utf-8")).digest()
        return int.from_bytes(digest[:4], "big") % self._num_partitions

    def append(
        self, *, destination_uri: str, topic: str, envelope: PubSubEnvelope
    ) -> PublishReceipt:
        partition = self._select_partition(envelope.partition_key)
        part_log = self._topics[topic][partition]
        offset = len(part_log)
        ack_token = f"{partition}:{offset}"
        msg_id = f"{topic}:{partition}:{offset}"
        msg = ReceivedMessage(
            topic=topic,
            ack_token=ack_token,
            key=envelope.partition_key,
            payload_bytes=envelope.payload_bytes,
            headers=MappingProxyType(envelope.to_wire_headers()),
            timestamp_utc=envelope.produced_at_utc,
            message_id=msg_id,
            partition=partition,
            offset=offset,
        )
        part_log.append(_InMemoryPartitionRecord(partition=partition, offset=offset, message=msg))
        return PublishReceipt(
            destination_uri=destination_uri,
            topic=topic,
            message_id=msg_id,
            broker_ref=ack_token,
            partition=partition,
            offset=offset,
        )

    def read_partitioned_batch(
        self, *, topic: str, group_id: str, max_records: int
    ) -> list[_InMemoryPartitionRecord]:
        batch: list[_InMemoryPartitionRecord] = []
        partitions = self._topics.get(topic)
        if not partitions:
            return batch
        sorted_parts = sorted(partitions.keys())
        rot_key = (group_id, topic)
        start_idx = self._read_rotation[rot_key] % len(sorted_parts)
        ordered_parts = sorted_parts[start_idx:] + sorted_parts[:start_idx]
        self._read_rotation[rot_key] = (start_idx + 1) % len(sorted_parts)

        for partition in ordered_parts:
            if len(batch) >= max_records:
                break
            part_log = partitions[partition]
            cursor = self._committed_offsets[(group_id, topic, partition)]
            remaining = max_records - len(batch)
            batch.extend(part_log[cursor : cursor + remaining])
        return batch

    def read_batch(self, *, topic: str, group_id: str, max_records: int) -> list[ReceivedMessage]:
        return [
            rec.message
            for rec in self.read_partitioned_batch(
                topic=topic, group_id=group_id, max_records=max_records
            )
        ]

    def commit_offset(self, *, group_id: str, topic: str, partition: int, next_offset: int) -> None:
        self._committed_offsets[(group_id, topic, partition)] = next_offset

    def topic_messages(self, topic: str) -> list[ReceivedMessage]:
        partitions = self._topics.get(topic, {})
        items: list[ReceivedMessage] = []
        for partition in sorted(partitions.keys()):
            items.extend(rec.message for rec in partitions[partition])
        return items


class InMemoryMessagePublisher(MessagePublisherPort):
    """Publisher backed by InMemoryEventBus with atomic batch schema pre-validation."""

    def __init__(
        self,
        bus: InMemoryEventBus,
        *,
        schema_validator: SchemaValidatorPort | None = None,
        allowed_scheme: str | None = BrokerScheme.MEMORY.value,
    ) -> None:
        self._bus = bus
        self._schema_validator = schema_validator
        self._allowed_scheme = allowed_scheme.strip().lower() if allowed_scheme else None
        self._started = False
        self._closed = False

    async def start(self) -> None:
        if self._closed:
            raise RuntimeError("InMemoryMessagePublisher has been closed and cannot be restarted.")
        self._started = True

    async def publish(
        self,
        destination_uri: str,
        envelope: PubSubEnvelope,
    ) -> Result[PublishReceipt, DomainError]:
        res = await self.publish_batch(destination_uri, (envelope,))
        if res.is_err:
            return Result.fail(res.unwrap_err())
        return Result.ok(res.unwrap()[0])

    async def publish_batch(
        self,
        destination_uri: str,
        envelopes: Sequence[PubSubEnvelope],
    ) -> Result[tuple[PublishReceipt, ...], DomainError]:
        if self._closed:
            return Result.fail(
                InternalError(
                    code="PRODUCER_CLOSED",
                    message="InMemoryMessagePublisher has already been closed.",
                    remediation_hint="Create a new InMemoryMessagePublisher instance before publishing.",
                )
            )
        parsed = parse_broker_uri(destination_uri)
        if parsed.is_err:
            return Result.fail(parsed.unwrap_err())
        scheme, topic = parsed.unwrap()
        if self._allowed_scheme is not None and scheme != self._allowed_scheme:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_BROKER_SCHEME",
                    message=(
                        f"InMemoryMessagePublisher expects '{self._allowed_scheme}://' "
                        f"(got '{scheme}://')."
                    ),
                    remediation_hint=(
                        f"Use a '{self._allowed_scheme}://' URI or route via BrokerTransportRegistry."
                    ),
                )
            )
        if not envelopes:
            return Result.ok(())
        if self._schema_validator is not None:
            for envelope in envelopes:
                val_res = self._schema_validator.validate(
                    topic=topic,
                    payload_bytes=envelope.payload_bytes,
                    schema_id=envelope.schema_id,
                )
                if val_res.is_err:
                    return Result.fail(val_res.unwrap_err())
        receipts = tuple(
            self._bus.append(destination_uri=destination_uri, topic=topic, envelope=envelope)
            for envelope in envelopes
        )
        return Result.ok(receipts)

    async def flush(self) -> None:
        return None

    async def close(self) -> None:
        self._started = False
        self._closed = True


class InMemoryBatchConsumer(BatchConsumerPort):
    """Micro-batch consumer over InMemoryEventBus with strict fail-closed DLQ & error parity."""

    def __init__(
        self,
        bus: InMemoryEventBus,
        *,
        source_uri: str,
        group_id: str,
        handler: BatchMessageHandler,
        dlq_publisher: MessagePublisherPort | None = None,
        dlq_destination_uri: str | None = None,
        max_batch_size: int = 1000,
        allowed_scheme: str | None = BrokerScheme.MEMORY.value,
    ) -> None:
        parsed = parse_broker_uri(source_uri)
        if parsed.is_err:
            raise ValueError(parsed.unwrap_err().message)
        scheme, topic = parsed.unwrap()
        if allowed_scheme is not None and scheme != allowed_scheme.strip().lower():
            raise ValueError(
                f"InMemoryBatchConsumer expects '{allowed_scheme}://' (got '{scheme}://')."
            )
        if dlq_destination_uri is not None:
            dlq_parsed = parse_broker_uri(dlq_destination_uri)
            if dlq_parsed.is_err:
                raise ValueError(dlq_parsed.unwrap_err().message)
        if not group_id.strip():
            raise ValueError("group_id must be non-empty")
        if isinstance(max_batch_size, bool) or max_batch_size <= 0 or max_batch_size > 10_000:
            raise ValueError("max_batch_size must be between 1 and 10000")
        self._bus = bus
        self._topic = topic
        self._group_id = group_id.strip()
        self._handler = handler
        self._dlq_publisher = dlq_publisher
        self._dlq_uri = dlq_destination_uri or f"{scheme}://{dlq_topic_for(topic)}"
        self._max_batch_size = max_batch_size
        self._running = False
        self._op_lock = asyncio.Lock()

    async def start(self) -> None:
        async with self._op_lock:
            self._running = True

    async def stop(self) -> None:
        async with self._op_lock:
            self._running = False

    async def health_check(self) -> bool:
        return self._running

    async def consume_once(self) -> Result[int, DomainError]:
        async with self._op_lock:
            if not self._running:
                return Result.fail(
                    InternalError(
                        code="CONSUMER_NOT_STARTED",
                        message="InMemoryBatchConsumer must be started before consume_once().",
                        remediation_hint="Call await consumer.start() before consuming batches.",
                    )
                )
            records = self._bus.read_partitioned_batch(
                topic=self._topic,
                group_id=self._group_id,
                max_records=self._max_batch_size,
            )
            if not records:
                return Result.ok(0)

            batch = [rec.message for rec in records]
            try:
                disposition = await self._handler(batch)
            except Exception as exc:  # noqa: BLE001  # Parity with KafkaBatchConsumer boundary safety
                safe_err = scrub_string_value(str(exc))
                logger.error(
                    "in_memory_batch_handler_unhandled_error",
                    topic=self._topic,
                    batch_size=len(batch),
                    error_type=type(exc).__name__,
                    error=safe_err,
                )
                return Result.fail(
                    TransientError(
                        code="BATCH_HANDLER_FAILED",
                        message=f"Micro-batch handler raised unexpected error: {safe_err}",
                        remediation_hint="Offsets were not advanced; inspect handler logs.",
                    )
                )

            by_partition: dict[int, list[_InMemoryPartitionRecord]] = defaultdict(list)
            for rec in records:
                by_partition[rec.partition].append(rec)

            committed_count = 0
            first_dlq_error: DomainError | None = None

            for partition, part_recs in by_partition.items():
                part_recs.sort(key=lambda r: r.offset)
                advance_to: int | None = None
                for rec in part_recs:
                    verdict = disposition.verdict_for(rec.message)
                    if verdict is ConsumerVerdict.NACK:
                        break
                    if verdict is ConsumerVerdict.REJECT:
                        dlq_res = await self._route_to_dlq(rec.message)
                        if dlq_res.is_err:
                            if first_dlq_error is None:
                                first_dlq_error = dlq_res.unwrap_err()
                            break
                    advance_to = rec.offset + 1
                    committed_count += 1
                if advance_to is not None:
                    self._bus.commit_offset(
                        group_id=self._group_id,
                        topic=self._topic,
                        partition=partition,
                        next_offset=advance_to,
                    )

            if first_dlq_error is not None:
                return Result.fail(first_dlq_error)
            return Result.ok(committed_count)

    async def _route_to_dlq(self, msg: ReceivedMessage) -> Result[None, DomainError]:
        if self._dlq_publisher is None:
            return Result.fail(
                InternalError(
                    code="DLQ_PUBLISHER_NOT_CONFIGURED",
                    message=(
                        f"Cannot REJECT message {msg.message_id} without a configured DLQ publisher."
                    ),
                    remediation_hint="Inject dlq_publisher into InMemoryBatchConsumer for fail-closed DLQ routing.",
                )
            )
        dlq_env_res = build_dlq_envelope(msg)
        if dlq_env_res.is_err:
            return Result.fail(dlq_env_res.unwrap_err())
        try:
            dlq_res = await self._dlq_publisher.publish(self._dlq_uri, dlq_env_res.unwrap())
        except Exception as exc:  # noqa: BLE001  # Boundary guard for external DLQ publisher plugins
            safe_err = scrub_string_value(str(exc))
            logger.error(
                "in_memory_dlq_publish_unhandled_error",
                topic=self._topic,
                ack_token=msg.ack_token,
                partition=msg.partition,
                offset=msg.offset,
                error=safe_err,
            )
            return Result.fail(
                TransientError(
                    code="DLQ_PUBLISH_FAILED",
                    message=f"DLQ publisher raised unexpected error for '{msg.message_id}': {safe_err}",
                    remediation_hint="Inspect DLQ publisher plugin; offset was not advanced.",
                )
            )
        if dlq_res.is_err:
            logger.error(
                "in_memory_dlq_publish_failed",
                topic=self._topic,
                ack_token=msg.ack_token,
                partition=msg.partition,
                offset=msg.offset,
                error_code=dlq_res.unwrap_err().code,
            )
            return Result.fail(dlq_res.unwrap_err())
        return Result.ok(None)


class InMemoryBrokerPlugin:
    """BrokerTransportPlugin registering ``memory://`` backed by a shared InMemoryEventBus."""

    def __init__(self, bus: InMemoryEventBus | None = None) -> None:
        self._bus = bus or InMemoryEventBus()

    @property
    def bus(self) -> InMemoryEventBus:
        return self._bus

    @property
    def scheme(self) -> str:
        return BrokerScheme.MEMORY.value

    def build_publisher(
        self,
        *,
        schema_validator: SchemaValidatorPort | None = None,
    ) -> MessagePublisherPort:
        return InMemoryMessagePublisher(self._bus, schema_validator=schema_validator)

    def build_consumer(
        self,
        *,
        source_uri: str,
        group_id: str,
        handler: BatchMessageHandler,
        dlq_publisher: MessagePublisherPort | None = None,
        dlq_destination_uri: str | None = None,
        max_batch_size: int = 1000,
        max_batch_wait_ms: int = 200,
    ) -> BatchConsumerPort:
        _ = max_batch_wait_ms
        return InMemoryBatchConsumer(
            self._bus,
            source_uri=source_uri,
            group_id=group_id,
            handler=handler,
            dlq_publisher=dlq_publisher,
            dlq_destination_uri=dlq_destination_uri,
            max_batch_size=max_batch_size,
        )
