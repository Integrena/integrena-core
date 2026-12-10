"""Unit tests for the deterministic in-memory Pub/Sub event bus, publisher, and consumer."""

from __future__ import annotations

from collections.abc import Sequence

import pytest

from pubsub import (
    BatchDisposition,
    BrokerTransportRegistry,
    ConsumerVerdict,
    InMemoryBatchConsumer,
    InMemoryBrokerPlugin,
    InMemoryEventBus,
    InMemoryMessagePublisher,
    PubSubEnvelope,
    ReceivedMessage,
)
from seedwork import DomainError, Result, ValidationError


class _PassSchemaValidator:
    def validate(
        self, *, topic: str, payload_bytes: bytes, schema_id: str | None = None
    ) -> Result[None, DomainError]:
        _ = (topic, payload_bytes, schema_id)
        return Result.ok(None)


class _RejectSecondSchemaValidator:
    def validate(
        self, *, topic: str, payload_bytes: bytes, schema_id: str | None = None
    ) -> Result[None, DomainError]:
        _ = (topic, schema_id)
        if b"invalid" in payload_bytes:
            return Result.fail(
                ValidationError(
                    code="SCHEMA_VALIDATION_FAILED", message="Payload failed JSON Schema check."
                )
            )
        return Result.ok(None)


@pytest.mark.unit
async def test_in_memory_bus_handles_ack_nack_reject_dlq() -> None:
    bus = InMemoryEventBus(num_partitions=1)
    registry = BrokerTransportRegistry(plugins=(InMemoryBrokerPlugin(bus),))
    pub = registry.build_publisher(
        "memory://events.telemetry.realtime", schema_validator=_PassSchemaValidator()
    ).unwrap()
    await pub.start()

    envs = [
        PubSubEnvelope.create(
            event_type="telemetry.recorded", payload_bytes=b"good-1", partition_key="k1"
        ).unwrap(),
        PubSubEnvelope.create(
            event_type="telemetry.recorded", payload_bytes=b"poison", partition_key="k1"
        ).unwrap(),
        PubSubEnvelope.create(
            event_type="telemetry.recorded", payload_bytes=b"retry-me", partition_key="k1"
        ).unwrap(),
    ]
    batch_res = await pub.publish_batch("memory://events.telemetry.realtime", envs)
    assert batch_res.is_ok
    assert len(batch_res.unwrap()) == 3

    attempts = 0

    async def _handler(msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        nonlocal attempts
        attempts += 1
        overrides: dict[tuple[int, int], ConsumerVerdict] = {}
        for m in msgs:
            if m.payload_bytes == b"poison":
                overrides[(m.partition, m.offset)] = ConsumerVerdict.REJECT
            elif m.payload_bytes == b"retry-me" and attempts == 1:
                overrides[(m.partition, m.offset)] = ConsumerVerdict.NACK
        return BatchDisposition.with_overrides(
            default_verdict=ConsumerVerdict.ACK, overrides=overrides
        )

    consumer = registry.build_consumer(
        source_uri="memory://events.telemetry.realtime",
        group_id="telemetry-workers",
        handler=_handler,
        dlq_publisher=pub,
    ).unwrap()

    unstarted = await consumer.consume_once()
    assert unstarted.is_err
    assert unstarted.unwrap_err().code == "CONSUMER_NOT_STARTED"

    await consumer.start()
    assert await consumer.health_check()

    first = await consumer.consume_once()
    assert first.is_ok
    assert first.unwrap() == 2

    dlq_msgs = bus.topic_messages("events.telemetry.realtime.dlq")
    assert len(dlq_msgs) == 1
    assert dlq_msgs[0].payload_bytes == b"poison"

    second = await consumer.consume_once()
    assert second.is_ok
    assert second.unwrap() == 1

    third = await consumer.consume_once()
    assert third.is_ok
    assert third.unwrap() == 0

    await consumer.stop()
    await pub.flush()
    await pub.close()


@pytest.mark.unit
async def test_in_memory_consumer_fails_closed_when_rejecting_without_dlq_publisher() -> None:
    bus = InMemoryEventBus(num_partitions=1)
    pub = InMemoryMessagePublisher(bus)
    env = PubSubEnvelope.create(event_type="telemetry.recorded", payload_bytes=b"bad").unwrap()
    assert (await pub.publish("memory://events.telemetry.realtime", env)).is_ok

    async def _reject_all(_msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        return BatchDisposition.reject_all()

    consumer = InMemoryBatchConsumer(
        bus,
        source_uri="memory://events.telemetry.realtime",
        group_id="g1",
        handler=_reject_all,
        dlq_publisher=None,
    )
    await consumer.start()
    res = await consumer.consume_once()
    assert res.is_err
    assert res.unwrap_err().code == "DLQ_PUBLISHER_NOT_CONFIGURED"
    assert bus.topic_messages("events.telemetry.realtime.dlq") == []


@pytest.mark.unit
async def test_in_memory_consumer_catches_handler_exception_without_advancing_offset() -> None:
    bus = InMemoryEventBus(num_partitions=1)
    pub = InMemoryMessagePublisher(bus)
    env = PubSubEnvelope.create(event_type="telemetry.recorded", payload_bytes=b"payload").unwrap()
    assert (await pub.publish("memory://events.telemetry.realtime", env)).is_ok

    should_crash = True

    async def _flaky(_msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        if should_crash:
            raise RuntimeError("boom bearer secret_token_123")
        return BatchDisposition.ack_all()

    consumer = InMemoryBatchConsumer(
        bus,
        source_uri="memory://events.telemetry.realtime",
        group_id="g1",
        handler=_flaky,
    )
    await consumer.start()
    failed = await consumer.consume_once()
    assert failed.is_err
    assert failed.unwrap_err().code == "BATCH_HANDLER_FAILED"
    assert "secret_token_123" not in failed.unwrap_err().message

    should_crash = False
    recovered = await consumer.consume_once()
    assert recovered.is_ok
    assert recovered.unwrap() == 1


@pytest.mark.unit
async def test_in_memory_publisher_validates_schema_atomically_across_batch() -> None:
    bus = InMemoryEventBus(num_partitions=1)
    pub = InMemoryMessagePublisher(bus, schema_validator=_RejectSecondSchemaValidator())
    envs = [
        PubSubEnvelope.create(event_type="telemetry.recorded", payload_bytes=b"valid").unwrap(),
        PubSubEnvelope.create(event_type="telemetry.recorded", payload_bytes=b"invalid").unwrap(),
    ]
    res = await pub.publish_batch("memory://events.telemetry.realtime", envs)
    assert res.is_err
    assert res.unwrap_err().code == "SCHEMA_VALIDATION_FAILED"
    assert bus.topic_messages("events.telemetry.realtime") == []


@pytest.mark.unit
async def test_in_memory_consumer_rotates_partitions_fairly() -> None:
    bus = InMemoryEventBus(num_partitions=2)
    pub = InMemoryMessagePublisher(bus)
    seen_partitions: list[int] = []
    # Publish enough distinct keys to populate both partitions with multiple records
    for idx in range(20):
        env = PubSubEnvelope.create(
            event_type="telemetry.recorded",
            payload_bytes=f"msg-{idx}".encode(),
            partition_key=f"key-{idx}",
        ).unwrap()
        assert (await pub.publish("memory://events.telemetry.realtime", env)).is_ok

    async def _collect(msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
        seen_partitions.extend(m.partition for m in msgs)
        return BatchDisposition.ack_all()

    consumer = InMemoryBatchConsumer(
        bus,
        source_uri="memory://events.telemetry.realtime",
        group_id="fair-group",
        handler=_collect,
        max_batch_size=1,
    )
    await consumer.start()
    for _ in range(4):
        assert (await consumer.consume_once()).is_ok
    assert set(seen_partitions) == {0, 1}


@pytest.mark.unit
async def test_in_memory_publisher_rejects_wrong_scheme() -> None:
    pub = InMemoryMessagePublisher(InMemoryEventBus())
    env = PubSubEnvelope.create(event_type="telemetry.recorded", payload_bytes=b"{}").unwrap()
    res = await pub.publish("kafka://events.telemetry.realtime", env)
    assert res.is_err
    assert res.unwrap_err().code == "UNSUPPORTED_BROKER_SCHEME"


@pytest.mark.unit
async def test_in_memory_publisher_rejects_publish_after_close() -> None:
    pub = InMemoryMessagePublisher(InMemoryEventBus())
    await pub.start()
    await pub.close()
    env = PubSubEnvelope.create(event_type="telemetry.recorded", payload_bytes=b"{}").unwrap()
    res = await pub.publish("memory://events.telemetry.realtime", env)
    assert res.is_err
    assert res.unwrap_err().code == "PRODUCER_CLOSED"
    with pytest.raises(RuntimeError, match="closed"):
        await pub.start()
