"""Unit tests for librdkafka KafkaMessagePublisher and KafkaBatchConsumer with injected fakes."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Sequence
from dataclasses import dataclass

import pytest
from confluent_kafka import TIMESTAMP_NOT_AVAILABLE, KafkaError, KafkaException, TopicPartition

from canonical import DomainError, Result
from pubsub import (
    BatchDisposition,
    ConsumerVerdict,
    InMemoryEventBus,
    InMemoryMessagePublisher,
    KafkaBatchConsumer,
    KafkaConsumerConfig,
    KafkaMessagePublisher,
    KafkaProducerConfig,
    PubSubEnvelope,
    ReceivedMessage,
)
from pubsub.adapters.kafka._auth import (
    ConfluentConsumerAdapter,
    DeliveryCallbackFn,
    LibrdkafkaMessageProtocol,
    PartitionRebalanceHook,
    TopicPartitionResultProtocol,
    parse_librdkafka_message,
)


@dataclass(frozen=True)
class _FakeTopicPartitionResult:
    topic: str
    partition: int
    offset: int
    error: KafkaError | None = None


class _PassSchemaValidator:
    def validate(
        self, *, topic: str, payload_bytes: bytes, schema_id: str | None = None
    ) -> Result[None, DomainError]:
        _ = (topic, payload_bytes, schema_id)
        return Result.ok(None)


class _FakeLibrdkafkaMessage:
    def __init__(
        self,
        *,
        topic: str | None = "events.telemetry.realtime",
        partition: int | None = 0,
        offset: int | None = 0,
        key: bytes | None = None,
        value: bytes | None = None,
        headers: Sequence[tuple[str, bytes | str | None]] | None = None,
        error: KafkaError | None = None,
        timestamp_type: int = 1,
        timestamp_ms: int = 1700000000000,
    ) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._key = key
        self._value = value
        self._headers = headers
        self._error = error
        self._timestamp_type = timestamp_type
        self._timestamp_ms = timestamp_ms

    def topic(self) -> str | None:
        return self._topic

    def partition(self) -> int | None:
        return self._partition

    def offset(self) -> int | None:
        return self._offset

    def key(self) -> bytes | None:
        return self._key

    def value(self) -> bytes | None:
        return self._value

    def headers(self) -> Sequence[tuple[str, bytes | str | None]] | None:
        return self._headers

    def error(self) -> KafkaError | None:
        return self._error

    def timestamp(self) -> tuple[int, int]:
        return (self._timestamp_type, self._timestamp_ms)


class _FakeLibrdkafkaProducer:
    def __init__(
        self,
        *,
        fail_produce_exc: bool = False,
        delivery_error: KafkaError | None = None,
        buffer_full_count: int = 0,
        always_buffer_full: bool = False,
        flush_remaining: int = 0,
    ) -> None:
        self.fail_produce_exc = fail_produce_exc
        self.delivery_error = delivery_error
        self.buffer_full_count = buffer_full_count
        self.always_buffer_full = always_buffer_full
        self.flush_remaining = flush_remaining
        self.sent_records: list[tuple[str, bytes | None, bytes | None]] = []
        self.poll_calls = 0
        self.flush_calls = 0
        self._pending: list[tuple[DeliveryCallbackFn, _FakeLibrdkafkaMessage]] = []
        self._offset = 0
        self._lock = threading.Lock()

    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        headers: list[tuple[str, bytes | str | None]] | None = None,
        on_delivery: DeliveryCallbackFn | None = None,
    ) -> None:
        _ = headers
        with self._lock:
            if self.fail_produce_exc:
                raise KafkaException("broker unreachable bearer secret_tok_123")
            if self.always_buffer_full:
                raise BufferError("local queue permanently full")
            if self.buffer_full_count > 0:
                self.buffer_full_count -= 1
                raise BufferError("local queue full")
            self.sent_records.append((topic, value, key))
            msg = _FakeLibrdkafkaMessage(topic=topic, partition=0, offset=self._offset)
            self._offset += 1
            if on_delivery is not None:
                self._pending.append((on_delivery, msg))

    def poll(self, timeout: float = -1) -> int:
        if self.always_buffer_full and timeout > 0:
            time.sleep(min(timeout, 0.02))
        with self._lock:
            self.poll_calls += 1
            pending = list(self._pending)
            self._pending.clear()
        for cb, msg in pending:
            cb(self.delivery_error, msg)
        return len(pending)

    def flush(self, timeout: float = -1) -> int:
        _ = timeout
        with self._lock:
            self.flush_calls += 1
            pending = list(self._pending)
            self._pending.clear()
        for cb, msg in pending:
            cb(self.delivery_error, msg)
        return self.flush_remaining


class _FakeLibrdkafkaConsumer:
    def __init__(
        self,
        *,
        batches: list[Sequence[LibrdkafkaMessageProtocol]] | None = None,
        fail_consume: bool = False,
        fail_commit: bool = False,
        commit_return_error: KafkaError | None = None,
        revoke_on_consume: bool = False,
    ) -> None:
        self.subscribed_topics: list[str] = []
        self.closed = False
        self.batches = list(batches or [])
        self.fail_consume = fail_consume
        self.fail_commit = fail_commit
        self.commit_return_error = commit_return_error
        self.revoke_on_consume = revoke_on_consume
        self.commits: list[list[TopicPartition]] = []
        self.seeks: list[TopicPartition] = []
        self._on_assign: PartitionRebalanceHook | None = None
        self._on_revoke: PartitionRebalanceHook | None = None
        self._on_lost: PartitionRebalanceHook | None = None

    def subscribe(
        self,
        topics: list[str],
        *,
        on_assign: PartitionRebalanceHook | None = None,
        on_revoke: PartitionRebalanceHook | None = None,
        on_lost: PartitionRebalanceHook | None = None,
    ) -> None:
        self.subscribed_topics = list(topics)
        self._on_assign = on_assign
        self._on_revoke = on_revoke
        self._on_lost = on_lost
        if on_assign is not None:
            on_assign([TopicPartition(topics[0], 0), TopicPartition(topics[0], 1)])

    def consume(
        self, num_messages: int = 1, timeout: float = -1
    ) -> Sequence[LibrdkafkaMessageProtocol]:
        _ = (num_messages, timeout)
        if self.fail_consume:
            raise KafkaException("consume timeout")
        if not self.batches:
            return []
        batch = self.batches.pop(0)
        if self.revoke_on_consume and self._on_revoke is not None:
            self._on_revoke([TopicPartition(self.subscribed_topics[0], 0)])
        return batch

    def commit(
        self, *, offsets: list[TopicPartition], asynchronous: bool = True
    ) -> Sequence[TopicPartitionResultProtocol] | None:
        _ = asynchronous
        if self.fail_commit:
            raise KafkaException("commit failed")
        if self.commit_return_error is not None:
            return [
                _FakeTopicPartitionResult(
                    topic=tp.topic,
                    partition=tp.partition,
                    offset=tp.offset,
                    error=self.commit_return_error,
                )
                for tp in offsets
            ]
        self.commits.append(list(offsets))
        return list(offsets)

    def seek(self, partition: TopicPartition) -> None:
        self.seeks.append(partition)

    def close(self) -> None:
        self.closed = True


@pytest.mark.unit
async def test_kafka_publisher_pipelines_batch_with_backpressure_retry() -> None:
    fake_prod = _FakeLibrdkafkaProducer(buffer_full_count=1)
    pub = KafkaMessagePublisher(
        KafkaProducerConfig(bootstrap_servers="redpanda:9092"),
        schema_validator=_PassSchemaValidator(),
        producer=fake_prod,
    )
    envs = [
        PubSubEnvelope.create(
            event_type="telemetry.recorded",
            payload_bytes=f"msg-{i}".encode(),
            partition_key=f"K{i}",
        ).unwrap()
        for i in range(3)
    ]
    res = await pub.publish_batch("kafka://events.telemetry.realtime", envs)
    assert res.is_ok
    assert len(res.unwrap()) == 3
    assert len(fake_prod.sent_records) == 3
    assert fake_prod.poll_calls >= 1

    await pub.flush()
    await pub.close()
    assert fake_prod.flush_calls >= 2


@pytest.mark.unit
async def test_kafka_publisher_supports_concurrent_publish_batches_cleanly() -> None:
    fake_prod = _FakeLibrdkafkaProducer()
    pub = KafkaMessagePublisher(
        KafkaProducerConfig(bootstrap_servers="redpanda:9092"),
        producer=fake_prod,
    )
    batch_a = [
        PubSubEnvelope.create(event_type="telemetry.a", payload_bytes=b"a1").unwrap(),
        PubSubEnvelope.create(event_type="telemetry.a", payload_bytes=b"a2").unwrap(),
    ]
    batch_b = [
        PubSubEnvelope.create(event_type="telemetry.b", payload_bytes=b"b1").unwrap(),
    ]
    res_a, res_b = await asyncio.gather(
        pub.publish_batch("kafka://events.telemetry.a", batch_a),
        pub.publish_batch("kafka://events.telemetry.b", batch_b),
    )
    assert res_a.is_ok
    assert res_b.is_ok
    assert len(res_a.unwrap()) == 2
    assert len(res_b.unwrap()) == 1


@pytest.mark.unit
async def test_kafka_publisher_aborts_when_buffer_backpressure_exceeds_deadline() -> None:
    fake_prod = _FakeLibrdkafkaProducer(always_buffer_full=True)
    pub = KafkaMessagePublisher(
        KafkaProducerConfig(
            bootstrap_servers="redpanda:9092",
            request_timeout_ms=100,
            delivery_timeout_ms=100,
        ),
        producer=fake_prod,
    )
    env = PubSubEnvelope.create(event_type="telemetry.recorded", payload_bytes=b"{}").unwrap()
    res = await pub.publish("kafka://events.telemetry.realtime", env)
    assert res.is_err
    assert res.unwrap_err().code == "KAFKA_PUBLISH_FAILED"


@pytest.mark.unit
async def test_kafka_publisher_rejects_wrong_scheme_or_closed_state() -> None:
    pub = KafkaMessagePublisher(
        KafkaProducerConfig(bootstrap_servers="redpanda:9092"),
        producer=_FakeLibrdkafkaProducer(),
    )
    env = PubSubEnvelope.create(event_type="telemetry.recorded", payload_bytes=b"{}").unwrap()
    wrong = await pub.publish("memory://events.telemetry.realtime", env)
    assert wrong.is_err
    assert wrong.unwrap_err().code == "UNSUPPORTED_BROKER_SCHEME"

    await pub.close()
    closed = await pub.publish("kafka://events.telemetry.realtime", env)
    assert closed.is_err
    assert closed.unwrap_err().code == "PRODUCER_CLOSED"


@pytest.mark.unit
async def test_kafka_publisher_maps_produce_exception_safely() -> None:
    env = PubSubEnvelope.create(event_type="telemetry.recorded", payload_bytes=b"{}").unwrap()
    exc_pub = KafkaMessagePublisher(
        KafkaProducerConfig(bootstrap_servers="redpanda:9092"),
        producer=_FakeLibrdkafkaProducer(fail_produce_exc=True),
    )
    res_exc = await exc_pub.publish("kafka://events.telemetry.realtime", env)
    assert res_exc.is_err
    assert res_exc.unwrap_err().code == "KAFKA_PUBLISH_FAILED"
    assert "secret_tok_123" not in res_exc.unwrap_err().message


@pytest.mark.unit
async def test_kafka_publisher_maps_delivery_callback_error() -> None:
    env = PubSubEnvelope.create(event_type="telemetry.recorded", payload_bytes=b"{}").unwrap()
    cb_pub = KafkaMessagePublisher(
        KafkaProducerConfig(bootstrap_servers="redpanda:9092"),
        producer=_FakeLibrdkafkaProducer(
            delivery_error=KafkaError(KafkaError._MSG_TIMED_OUT, "timed out")
        ),
    )
    res_cb = await cb_pub.publish("kafka://events.telemetry.realtime", env)
    assert res_cb.is_err
    assert res_cb.unwrap_err().code == "KAFKA_PUBLISH_FAILED"


@pytest.mark.unit
async def test_kafka_consumer_commits_partial_offset_seeks_nack_skips_eof() -> None:
    recs: list[LibrdkafkaMessageProtocol] = [
        _FakeLibrdkafkaMessage(
            offset=10, key=b"K1", value=b"ok", headers=[("x-event-type", b"telemetry")]
        ),
        _FakeLibrdkafkaMessage(
            offset=11, key=b"K2", value=b"bad", headers=[("x-event-type", b"telemetry")]
        ),
        _FakeLibrdkafkaMessage(
            offset=12, key=b"K3", value=b"nack", headers=[("x-event-type", b"telemetry")]
        ),
        _FakeLibrdkafkaMessage(offset=13, error=KafkaError(KafkaError._PARTITION_EOF, "eof")),
    ]
    fake_cons = _FakeLibrdkafkaConsumer(batches=[recs])
    dlq_bus = InMemoryEventBus(num_partitions=1)
    dlq_pub = InMemoryMessagePublisher(dlq_bus)

    async def _handler(msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        return BatchDisposition.with_overrides(
            default_verdict=ConsumerVerdict.ACK,
            overrides={
                (msgs[1].partition, msgs[1].offset): ConsumerVerdict.REJECT,
                (msgs[2].partition, msgs[2].offset): ConsumerVerdict.NACK,
            },
        )

    consumer = KafkaBatchConsumer(
        KafkaConsumerConfig(
            bootstrap_servers="redpanda:9092",
            group_id="g1",
            dlq_destination_uri="memory://events.telemetry.realtime.dlq",
        ),
        source_uri="kafka://events.telemetry.realtime",
        handler=_handler,
        dlq_publisher=dlq_pub,
        consumer=fake_cons,
    )
    await consumer.start()
    assert fake_cons.subscribed_topics == ["events.telemetry.realtime"]
    res = await consumer.consume_once()
    assert res.is_ok
    assert res.unwrap() == 2
    assert len(fake_cons.commits) == 1
    assert fake_cons.commits[0][0].offset == 12
    assert len(fake_cons.seeks) == 1
    assert fake_cons.seeks[0].offset == 12
    assert len(dlq_bus.topic_messages("events.telemetry.realtime.dlq")) == 1
    await consumer.stop()
    assert fake_cons.closed


@pytest.mark.unit
async def test_kafka_consumer_fails_closed_on_reject_without_dlq_publisher() -> None:
    rec = _FakeLibrdkafkaMessage(offset=5, key=b"K1", value=b"bad")
    fake_cons = _FakeLibrdkafkaConsumer(batches=[[rec]])

    async def _reject_all(_msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        return BatchDisposition.reject_all()

    consumer = KafkaBatchConsumer(
        KafkaConsumerConfig(bootstrap_servers="redpanda:9092", group_id="g1"),
        source_uri="kafka://events.telemetry.realtime",
        handler=_reject_all,
        dlq_publisher=None,
        consumer=fake_cons,
    )
    await consumer.start()
    res = await consumer.consume_once()
    assert res.is_err
    assert res.unwrap_err().code == "DLQ_PUBLISHER_NOT_CONFIGURED"
    assert fake_cons.commits == []
    assert fake_cons.seeks[0].offset == 5


@pytest.mark.unit
async def test_kafka_consumer_routes_oversized_poison_pill_safely_to_dlq() -> None:
    huge_rec = _FakeLibrdkafkaMessage(
        offset=9,
        key=b"K-HUGE",
        value=b"X" * (2 * 1024 * 1024 + 100),
        headers=[
            ("   ", b"ignored"),
            ("x-event-id", b"ig_evt_orig_1"),
            ("x-produced-at-utc", b"2026-06-01T00:00:00+00:00"),
            ("x-event-type", b"telemetry.oversized"),
        ],
    )
    fake_cons = _FakeLibrdkafkaConsumer(batches=[[huge_rec]])
    dlq_bus = InMemoryEventBus(num_partitions=1)
    dlq_pub = InMemoryMessagePublisher(dlq_bus)

    async def _reject_all(_msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        return BatchDisposition.reject_all()

    consumer = KafkaBatchConsumer(
        KafkaConsumerConfig(
            bootstrap_servers="redpanda:9092",
            group_id="g1",
            dlq_destination_uri="memory://events.telemetry.realtime.dlq",
        ),
        source_uri="kafka://events.telemetry.realtime",
        handler=_reject_all,
        dlq_publisher=dlq_pub,
        consumer=fake_cons,
    )
    await consumer.start()
    res = await consumer.consume_once()
    assert res.is_ok
    assert res.unwrap() == 1
    dlq_msgs = dlq_bus.topic_messages("events.telemetry.realtime.dlq")
    assert len(dlq_msgs) == 1
    assert len(dlq_msgs[0].payload_bytes) == 2 * 1024 * 1024 + 100
    assert dlq_msgs[0].headers["x-event-type"] == "telemetry.oversized"
    assert dlq_msgs[0].headers["x-dlq-original-event-id"] == "ig_evt_orig_1"
    assert dlq_msgs[0].headers["x-dlq-original-produced-at-utc"] == "2026-06-01T00:00:00+00:00"
    assert "   " not in dlq_msgs[0].headers


@pytest.mark.unit
async def test_kafka_consumer_rewinds_offsets_on_handler_exception() -> None:
    rec = _FakeLibrdkafkaMessage(offset=7, key=b"K1", value=b"boom")
    fake_cons = _FakeLibrdkafkaConsumer(batches=[[rec]])

    async def _exploding(_msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        raise RuntimeError("unexpected crash bearer secret_tok_555")

    consumer = KafkaBatchConsumer(
        KafkaConsumerConfig(bootstrap_servers="redpanda:9092", group_id="g1"),
        source_uri="kafka://events.telemetry.realtime",
        handler=_exploding,
        consumer=fake_cons,
    )
    await consumer.start()
    res = await consumer.consume_once()
    assert res.is_err
    assert res.unwrap_err().code == "BATCH_HANDLER_FAILED"
    assert "secret_tok_555" not in res.unwrap_err().message
    assert fake_cons.seeks[0].offset == 7
    assert fake_cons.commits == []


@pytest.mark.unit
async def test_kafka_consumer_detects_partial_commit_partition_error() -> None:
    rec = _FakeLibrdkafkaMessage(offset=1, key=b"K1", value=b"ok")
    fake_cons = _FakeLibrdkafkaConsumer(
        batches=[[rec]],
        commit_return_error=KafkaError(KafkaError._TRANSPORT, "rebalance in progress"),
    )

    async def _ack(_msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        return BatchDisposition.ack_all()

    consumer = KafkaBatchConsumer(
        KafkaConsumerConfig(bootstrap_servers="redpanda:9092", group_id="g1"),
        source_uri="kafka://events.telemetry.realtime",
        handler=_ack,
        consumer=fake_cons,
    )
    await consumer.start()
    res = await consumer.consume_once()
    assert res.is_err
    assert res.unwrap_err().code == "KAFKA_COMMIT_FAILED"
    assert fake_cons.seeks[0].offset == 1


@pytest.mark.unit
async def test_kafka_consumer_skips_seek_for_revoked_partition() -> None:
    rec = _FakeLibrdkafkaMessage(offset=4, key=b"K1", value=b"retry")
    fake_cons = _FakeLibrdkafkaConsumer(batches=[[rec]], revoke_on_consume=True)

    async def _nack(_msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        return BatchDisposition.nack_all()

    consumer = KafkaBatchConsumer(
        KafkaConsumerConfig(bootstrap_servers="redpanda:9092", group_id="g1"),
        source_uri="kafka://events.telemetry.realtime",
        handler=_nack,
        consumer=fake_cons,
    )
    await consumer.start()
    res = await consumer.consume_once()
    assert res.is_ok
    assert res.unwrap() == 0
    assert fake_cons.seeks == []


@pytest.mark.unit
async def test_kafka_consumer_maps_poll_message_commit_failures() -> None:
    rec = _FakeLibrdkafkaMessage(offset=1, key=b"K1", value=b"ok")

    async def _ack(_msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        return BatchDisposition.ack_all()

    poll_fail = KafkaBatchConsumer(
        KafkaConsumerConfig(bootstrap_servers="redpanda:9092", group_id="g1"),
        source_uri="kafka://events.telemetry.realtime",
        handler=_ack,
        consumer=_FakeLibrdkafkaConsumer(fail_consume=True),
    )
    await poll_fail.start()
    assert (await poll_fail.consume_once()).unwrap_err().code == "KAFKA_CONSUME_FAILED"

    err_msg = _FakeLibrdkafkaMessage(
        offset=2, error=KafkaError(KafkaError._TRANSPORT, "broker down")
    )
    msg_err_cons = KafkaBatchConsumer(
        KafkaConsumerConfig(bootstrap_servers="redpanda:9092", group_id="g1"),
        source_uri="kafka://events.telemetry.realtime",
        handler=_ack,
        consumer=_FakeLibrdkafkaConsumer(batches=[[err_msg]]),
    )
    await msg_err_cons.start()
    assert (await msg_err_cons.consume_once()).unwrap_err().code == "KAFKA_CONSUME_FAILED"

    commit_fail_cons = _FakeLibrdkafkaConsumer(batches=[[rec]], fail_commit=True)
    commit_fail = KafkaBatchConsumer(
        KafkaConsumerConfig(bootstrap_servers="redpanda:9092", group_id="g1"),
        source_uri="kafka://events.telemetry.realtime",
        handler=_ack,
        consumer=commit_fail_cons,
    )
    await commit_fail.start()
    assert (await commit_fail.consume_once()).unwrap_err().code == "KAFKA_COMMIT_FAILED"
    assert commit_fail_cons.seeks[0].offset == 1


@pytest.mark.unit
def test_parse_librdkafka_message_rejects_negative_coordinates() -> None:
    bad_partition = _FakeLibrdkafkaMessage(partition=-1, offset=0)
    res_bad = parse_librdkafka_message(bad_partition)
    assert res_bad.is_err
    assert res_bad.unwrap_err().code == "INVALID_KAFKA_MESSAGE_METADATA"


@pytest.mark.unit
def test_parse_librdkafka_message_handles_unavailable_timestamp() -> None:
    no_ts = _FakeLibrdkafkaMessage(
        partition=1,
        offset=5,
        value=b"ok",
        timestamp_type=TIMESTAMP_NOT_AVAILABLE,
        timestamp_ms=-1,
    )
    res_ok = parse_librdkafka_message(no_ts)
    assert res_ok.is_ok
    parsed = res_ok.unwrap()
    assert parsed.partition == 1
    assert parsed.offset == 5
    assert parsed.timestamp_utc.tzinfo is not None


@pytest.mark.unit
async def test_kafka_consumer_applies_nack_seeks_despite_partial_commit_error() -> None:
    recs: list[LibrdkafkaMessageProtocol] = [
        _FakeLibrdkafkaMessage(partition=0, offset=10, key=b"K0", value=b"nack-me"),
        _FakeLibrdkafkaMessage(partition=1, offset=20, key=b"K1", value=b"ack-then-fail-commit"),
    ]
    fake_cons = _FakeLibrdkafkaConsumer(
        batches=[recs],
        commit_return_error=KafkaError(KafkaError._TRANSPORT, "partial commit err"),
    )

    async def _handler(msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        return BatchDisposition.with_overrides(
            default_verdict=ConsumerVerdict.ACK,
            overrides={(0, 10): ConsumerVerdict.NACK},
        )

    consumer = KafkaBatchConsumer(
        KafkaConsumerConfig(bootstrap_servers="redpanda:9092", group_id="g1"),
        source_uri="kafka://events.telemetry.realtime",
        handler=_handler,
        consumer=fake_cons,
    )
    await consumer.start()
    res = await consumer.consume_once()
    assert res.is_err
    assert res.unwrap_err().code == "KAFKA_COMMIT_FAILED"
    seek_coords = {(tp.partition, tp.offset) for tp in fake_cons.seeks}
    assert (0, 10) in seek_coords
    assert (1, 20) in seek_coords


@pytest.mark.unit
async def test_kafka_consumer_rewinds_valid_messages_on_mid_batch_error() -> None:
    recs: list[LibrdkafkaMessageProtocol] = [
        _FakeLibrdkafkaMessage(partition=0, offset=5, key=b"K0", value=b"valid"),
        _FakeLibrdkafkaMessage(
            partition=0, offset=6, error=KafkaError(KafkaError._TRANSPORT, "mid-batch error")
        ),
    ]
    fake_cons = _FakeLibrdkafkaConsumer(batches=[recs])

    async def _ack(_msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        return BatchDisposition.ack_all()

    consumer = KafkaBatchConsumer(
        KafkaConsumerConfig(bootstrap_servers="redpanda:9092", group_id="g1"),
        source_uri="kafka://events.telemetry.realtime",
        handler=_ack,
        consumer=fake_cons,
    )
    await consumer.start()
    res = await consumer.consume_once()
    assert res.is_err
    assert res.unwrap_err().code == "KAFKA_CONSUME_FAILED"
    assert any(tp.partition == 0 and tp.offset == 5 for tp in fake_cons.seeks)


@pytest.mark.unit
async def test_kafka_publisher_fails_fast_on_early_enqueue_delivery_error() -> None:
    fake_prod = _FakeLibrdkafkaProducer(
        buffer_full_count=1,
        delivery_error=KafkaError(KafkaError._MSG_TIMED_OUT, "delivery err"),
    )
    pub = KafkaMessagePublisher(
        KafkaProducerConfig(
            bootstrap_servers="redpanda:9092",
            request_timeout_ms=5000,
            delivery_timeout_ms=10_000,
        ),
        producer=fake_prod,
    )
    envs = [
        PubSubEnvelope.create(
            event_type="telemetry.recorded", payload_bytes=f"m-{i}".encode()
        ).unwrap()
        for i in range(5)
    ]
    t0 = time.monotonic()
    res = await pub.publish_batch("kafka://events.telemetry.realtime", envs)
    elapsed = time.monotonic() - t0
    assert res.is_err
    assert res.unwrap_err().code == "KAFKA_PUBLISH_FAILED"
    # Must NOT hang for delivery_timeout_ms (10s)!
    assert elapsed < 2.0


@pytest.mark.unit
def test_confluent_consumer_adapter_subscribe_accepts_none_hooks() -> None:
    adapter = ConfluentConsumerAdapter(
        {
            "bootstrap.servers": "localhost:9092",
            "group.id": "test-none-hooks",
            "enable.auto.commit": False,
        }
    )
    try:
        adapter.subscribe(
            ["events.telemetry.realtime"], on_assign=None, on_revoke=None, on_lost=None
        )
    finally:
        adapter.close()
