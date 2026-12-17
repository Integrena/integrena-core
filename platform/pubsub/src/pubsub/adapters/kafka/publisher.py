"""High-throughput librdkafka (confluent-kafka) pipelined publisher adapter."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Sequence

import structlog
from confluent_kafka import KafkaError, KafkaException

from pubsub.adapters.kafka._auth import (
    ConfluentProducerAdapter,
    LibrdkafkaConfigValue,
    LibrdkafkaMessageProtocol,
    LibrdkafkaProducerProtocol,
    build_librdkafka_security_config,
)
from pubsub.domain import (
    KAFKA_WIRE_FRAMING_HEADROOM_BYTES,
    BrokerScheme,
    KafkaProducerConfig,
    PublishReceipt,
    PubSubEnvelope,
)
from pubsub.ports import (
    MessagePublisherPort,
    OAuthTokenProviderPort,
    SchemaValidatorPort,
)
from pubsub.registry import parse_broker_uri
from security import scrub_string_value
from seedwork import DomainError, InternalError, Result, TransientError, ValidationError

logger = structlog.get_logger(__name__)


class _BatchDeliveryTracker:
    """Thread-safe per-batch delivery tracker isolating concurrent publish_batch callers."""

    __slots__ = (
        "_destination_uri",
        "_done",
        "_errors",
        "_lock",
        "_receipts",
        "_remaining",
        "_topic",
    )

    def __init__(self, *, destination_uri: str, topic: str, count: int) -> None:
        self._destination_uri = destination_uri
        self._topic = topic
        self._receipts: list[PublishReceipt | None] = [None] * count
        self._errors: list[str] = []
        self._remaining = count
        self._lock = threading.Lock()
        self._done = threading.Event()
        if count == 0:
            self._done.set()

    def record_delivery(
        self, slot: int, err: KafkaError | None, delivered: LibrdkafkaMessageProtocol
    ) -> None:
        with self._lock:
            if err is not None:
                self._errors.append(scrub_string_value(str(err)))
            else:
                msg_topic = delivered.topic() or self._topic
                msg_part = delivered.partition()
                msg_off = delivered.offset()
                if msg_part is None or msg_part < 0 or msg_off is None or msg_off < 0:
                    self._errors.append(
                        f"Broker returned invalid delivery coordinates (partition={msg_part}, offset={msg_off})"
                    )
                else:
                    self._receipts[slot] = PublishReceipt(
                        destination_uri=self._destination_uri,
                        topic=msg_topic,
                        message_id=f"{msg_topic}:{msg_part}:{msg_off}",
                        broker_ref=f"{msg_part}:{msg_off}",
                        partition=msg_part,
                        offset=msg_off,
                    )
            self._remaining -= 1
            if self._remaining <= 0:
                self._done.set()

    def record_enqueue_abort(self, *, unqueued_count: int, reason: str | None = None) -> None:
        with self._lock:
            if reason is not None:
                self._errors.append(reason)
            if unqueued_count > 0:
                self._remaining -= unqueued_count
            if self._remaining <= 0:
                self._done.set()

    @property
    def is_done(self) -> bool:
        return self._done.is_set()

    def has_errors(self) -> bool:
        with self._lock:
            return bool(self._errors)

    def snapshot(self) -> tuple[list[PublishReceipt | None], list[str], int]:
        with self._lock:
            return (list(self._receipts), list(self._errors), self._remaining)


class _SlotDeliveryCallback:
    """Zero-closure slotted callback binding a batch tracker and slot index."""

    __slots__ = ("_slot", "_tracker")

    def __init__(self, tracker: _BatchDeliveryTracker, slot: int) -> None:
        self._tracker = tracker
        self._slot = slot

    def __call__(self, err: KafkaError | None, delivered: LibrdkafkaMessageProtocol) -> None:
        self._tracker.record_delivery(self._slot, err, delivered)


class KafkaMessagePublisher(MessagePublisherPort):
    """Pipelined librdkafka producer with per-batch isolation and deadline-bounded backpressure."""

    def __init__(
        self,
        config: KafkaProducerConfig,
        *,
        schema_validator: SchemaValidatorPort | None = None,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
        producer: LibrdkafkaProducerProtocol | None = None,
    ) -> None:
        self._config = config
        self._schema_validator = schema_validator
        self._oauth_token_provider = oauth_token_provider
        self._producer = producer
        self._owns_producer = producer is None
        self._started = False
        self._closing = False
        self._closed = False
        self._fatal_error: str | None = None
        self._in_flight_publishes = 0
        self._lifecycle_lock = asyncio.Lock()
        self._all_drained = asyncio.Event()
        self._all_drained.set()

    def _build_producer_config(
        self, *, event_loop: asyncio.AbstractEventLoop | None = None
    ) -> dict[str, LibrdkafkaConfigValue]:
        cfg: dict[str, LibrdkafkaConfigValue] = {
            "bootstrap.servers": self._config.bootstrap_servers,
            "client.id": self._config.client_id,
            "acks": self._config.acks,
            "compression.type": self._config.compression_type,
            "linger.ms": self._config.linger_ms,
            "message.max.bytes": self._config.max_request_size + KAFKA_WIRE_FRAMING_HEADROOM_BYTES,
            "request.timeout.ms": self._config.request_timeout_ms,
            "delivery.timeout.ms": self._config.delivery_timeout_ms,
            "enable.idempotence": self._config.enable_idempotence,
        }
        cfg.update(
            build_librdkafka_security_config(
                self._config.security,
                oauth_token_provider=self._oauth_token_provider,
                event_loop=event_loop,
            )
        )
        return cfg

    def _on_fatal_error(self, message: str) -> None:
        self._fatal_error = message

    async def start(self) -> None:
        async with self._lifecycle_lock:
            if self._closed or self._closing:
                raise RuntimeError("KafkaMessagePublisher has been closed and cannot be restarted.")
            if self._started:
                return
            if self._producer is None:
                loop = asyncio.get_running_loop()
                cfg = self._build_producer_config(event_loop=loop)
                try:
                    self._producer = await asyncio.to_thread(
                        ConfluentProducerAdapter, cfg, on_fatal_error=self._on_fatal_error
                    )
                except KafkaException as exc:
                    safe_err = scrub_string_value(str(exc))
                    logger.error("kafka_producer_start_failed", error=safe_err)
                    raise RuntimeError(f"librdkafka producer start failed: {safe_err}") from None
            self._started = True

    async def flush(self) -> None:
        if self._producer is not None and self._started:
            timeout_s = self._config.delivery_timeout_ms / 1000.0
            remaining = await asyncio.to_thread(self._producer.flush, timeout_s)
            if remaining > 0:
                logger.error(
                    "kafka_producer_flush_incomplete",
                    remaining_messages=remaining,
                    timeout_s=timeout_s,
                )

    async def close(self) -> None:
        async with self._lifecycle_lock:
            if self._closed:
                return
            self._closing = True
        await self._all_drained.wait()
        async with self._lifecycle_lock:
            try:
                if self._producer is not None and self._started:
                    timeout_s = self._config.delivery_timeout_ms / 1000.0
                    remaining = await asyncio.to_thread(self._producer.flush, timeout_s)
                    if remaining > 0:
                        logger.error(
                            "kafka_producer_close_flush_incomplete",
                            remaining_messages=remaining,
                            timeout_s=timeout_s,
                        )
            finally:
                self._started = False
                self._closed = True
                if self._owns_producer:
                    self._producer = None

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
        if self._fatal_error is not None:
            return Result.fail(
                InternalError(
                    code="KAFKA_PRODUCER_FATAL",
                    message=f"librdkafka producer entered a fatal error state: {self._fatal_error}",
                    remediation_hint="Recreate the KafkaMessagePublisher instance after resolving the broker/ACL fault.",
                )
            )
        if self._closed or self._closing:
            return Result.fail(
                InternalError(
                    code="PRODUCER_CLOSED",
                    message="KafkaMessagePublisher has already been closed.",
                    remediation_hint="Create a new KafkaMessagePublisher instance before publishing.",
                )
            )
        parsed = parse_broker_uri(destination_uri)
        if parsed.is_err:
            return Result.fail(parsed.unwrap_err())
        scheme, topic = parsed.unwrap()
        if scheme != BrokerScheme.KAFKA.value:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_BROKER_SCHEME",
                    message=(
                        f"KafkaMessagePublisher only supports 'kafka://' URIs (got '{scheme}://')."
                    ),
                    remediation_hint="Route non-Kafka URIs via BrokerTransportRegistry.",
                )
            )
        if not envelopes:
            return Result.ok(())

        if self._schema_validator is not None:
            for env in envelopes:
                val_res = self._schema_validator.validate(
                    topic=topic,
                    payload_bytes=env.payload_bytes,
                    schema_id=env.schema_id,
                )
                if val_res.is_err:
                    return Result.fail(val_res.unwrap_err())

        async with self._lifecycle_lock:
            if self._closed or self._closing:
                return Result.fail(
                    InternalError(
                        code="PRODUCER_CLOSED",
                        message="KafkaMessagePublisher has already been closed.",
                        remediation_hint="Create a new KafkaMessagePublisher instance before publishing.",
                    )
                )
            if not self._started:
                try:
                    if self._producer is None:
                        loop = asyncio.get_running_loop()
                        cfg = self._build_producer_config(event_loop=loop)
                        self._producer = await asyncio.to_thread(
                            ConfluentProducerAdapter, cfg, on_fatal_error=self._on_fatal_error
                        )
                    self._started = True
                except ValueError as exc:
                    safe_err = scrub_string_value(str(exc))
                    logger.error("kafka_producer_config_invalid", topic=topic, error=safe_err)
                    return Result.fail(
                        ValidationError(
                            code="INVALID_BROKER_CONFIG",
                            message=f"Invalid librdkafka producer configuration for '{topic}': {safe_err}",
                            remediation_hint="Verify bootstrap_servers, TLS certs, and SASL/OAuth configuration.",
                        )
                    )
                except (KafkaException, OSError, RuntimeError) as exc:
                    safe_err = scrub_string_value(str(exc))
                    logger.error("kafka_producer_start_failed", topic=topic, error=safe_err)
                    return Result.fail(
                        TransientError(
                            code="KAFKA_PUBLISH_FAILED",
                            message=f"Failed to initialize librdkafka producer for '{topic}': {safe_err}",
                            remediation_hint="Verify bootstrap_servers, TLS certs, and SASL credentials.",
                        )
                    )
            producer = self._producer
            if producer is None:
                return Result.fail(
                    InternalError(
                        code="PRODUCER_CLOSED",
                        message="KafkaMessagePublisher is not initialized.",
                        remediation_hint="Create a new KafkaMessagePublisher instance before publishing.",
                    )
                )
            self._in_flight_publishes += 1
            self._all_drained.clear()

        try:
            timeout_s = self._config.delivery_timeout_ms / 1000.0
            tracker = _BatchDeliveryTracker(
                destination_uri=destination_uri, topic=topic, count=len(envelopes)
            )

            def _produce_and_wait() -> tuple[list[PublishReceipt | None], list[str], int]:
                deadline = time.monotonic() + timeout_s
                backpressure_retries = 0
                enqueued_count = 0

                for idx, env in enumerate(envelopes):
                    key_bytes = env.partition_key.encode("utf-8") if env.partition_key else None
                    hdr_list: list[tuple[str, bytes | str | None]] = [
                        (k, v.encode("utf-8")) for k, v in env.to_wire_headers().items()
                    ]
                    callback = _SlotDeliveryCallback(tracker, idx)

                    enqueued = False
                    while True:
                        try:
                            producer.produce(
                                topic,
                                value=env.payload_bytes,
                                key=key_bytes,
                                headers=hdr_list,
                                on_delivery=callback,
                            )
                            enqueued = True
                            enqueued_count += 1
                            break
                        except BufferError:
                            backpressure_retries += 1
                            rem_s = deadline - time.monotonic()
                            if rem_s <= 0.0:
                                tracker.record_enqueue_abort(
                                    unqueued_count=len(envelopes) - enqueued_count,
                                    reason="librdkafka producer queue remained full until timeout",
                                )
                                break
                            producer.poll(min(0.05, rem_s))
                            if tracker.has_errors():
                                tracker.record_enqueue_abort(
                                    unqueued_count=len(envelopes) - enqueued_count,
                                )
                                break
                        except (KafkaException, OSError, RuntimeError) as exc:
                            tracker.record_enqueue_abort(
                                unqueued_count=len(envelopes) - enqueued_count,
                                reason=scrub_string_value(str(exc)),
                            )
                            break

                    if not enqueued:
                        break
                    if tracker.has_errors():
                        tracker.record_enqueue_abort(
                            unqueued_count=len(envelopes) - enqueued_count,
                        )
                        break

                if backpressure_retries > 0:
                    logger.warning(
                        "kafka_producer_backpressure_polled",
                        topic=topic,
                        batch_size=len(envelopes),
                        backpressure_retries=backpressure_retries,
                    )

                # Drain callbacks for all enqueued messages via poll() without blocking unrelated callers.
                while not tracker.is_done:
                    remaining_s = deadline - time.monotonic()
                    if remaining_s <= 0.0:
                        break
                    producer.poll(min(0.05, remaining_s))

                if not tracker.is_done:
                    producer.poll(0.0)

                return tracker.snapshot()

            raw_receipts, delivery_errors, remaining = await asyncio.to_thread(_produce_and_wait)
        finally:
            async with self._lifecycle_lock:
                self._in_flight_publishes -= 1
                if self._in_flight_publishes <= 0:
                    self._in_flight_publishes = 0
                    self._all_drained.set()

        if remaining > 0:
            delivery_errors.append(f"{remaining} messages timed out before broker acknowledgment")

        if delivery_errors:
            joined = "; ".join(delivery_errors[:3])
            logger.error(
                "kafka_publish_delivery_failed",
                topic=topic,
                batch_size=len(envelopes),
                fatal=self._fatal_error is not None,
                error=joined,
            )
            if self._fatal_error is not None:
                return Result.fail(
                    InternalError(
                        code="KAFKA_PRODUCER_FATAL",
                        message=(
                            f"librdkafka producer entered a fatal error state during delivery to "
                            f"'{topic}': {self._fatal_error}"
                        ),
                        remediation_hint=(
                            "Recreate the KafkaMessagePublisher instance after resolving the broker fault."
                        ),
                    )
                )
            return Result.fail(
                TransientError(
                    code="KAFKA_PUBLISH_FAILED",
                    message=f"Delivery failed for topic '{topic}': {joined}",
                    remediation_hint="Check broker ISR health, topic ACLs, and delivery timeout.",
                )
            )

        final_receipts = tuple(r for r in raw_receipts if r is not None)
        if len(final_receipts) != len(envelopes):
            return Result.fail(
                TransientError(
                    code="KAFKA_PUBLISH_FAILED",
                    message=(
                        f"Incomplete delivery receipts for '{topic}': "
                        f"expected {len(envelopes)}, received {len(final_receipts)}."
                    ),
                    remediation_hint="Retry publication idempotently and inspect broker delivery logs.",
                )
            )
        return Result.ok(final_receipts)
