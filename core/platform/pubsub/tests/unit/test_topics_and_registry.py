"""Unit tests for Pub/Sub topic validation, URI parsing, and BrokerTransportRegistry OCP routing."""

from __future__ import annotations

from collections.abc import Sequence

import pytest

from pubsub import (
    BatchDisposition,
    BatchMessageHandler,
    BrokerTransportRegistry,
    InMemoryBatchConsumer,
    InMemoryBrokerPlugin,
    InMemoryEventBus,
    InMemoryMessagePublisher,
    KafkaBatchConsumer,
    KafkaBrokerPlugin,
    KafkaMessagePublisher,
    MessagePublisherPort,
    ReceivedMessage,
    SchemaValidatorPort,
    dlq_topic_for,
    parse_broker_uri,
    validate_topic_name,
)


class _ExternalSqsPlugin:
    """Demonstrates OCP: external cloud plugin registers sqs:// without core cloud SDKs."""

    def __init__(self, bus: InMemoryEventBus) -> None:
        self._inner = InMemoryBrokerPlugin(bus)

    @property
    def scheme(self) -> str:
        return "sqs"

    def build_publisher(
        self,
        *,
        schema_validator: SchemaValidatorPort | None = None,
    ) -> MessagePublisherPort:
        return InMemoryMessagePublisher(
            self._inner.bus,
            schema_validator=schema_validator,
            allowed_scheme="sqs",
        )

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
    ) -> InMemoryBatchConsumer:
        _ = max_batch_wait_ms
        return InMemoryBatchConsumer(
            self._inner.bus,
            source_uri=source_uri,
            group_id=group_id,
            handler=handler,
            dlq_publisher=dlq_publisher,
            dlq_destination_uri=dlq_destination_uri,
            max_batch_size=max_batch_size,
            allowed_scheme="sqs",
        )


async def _ack_handler(_msgs: Sequence[ReceivedMessage]) -> BatchDisposition:
    return BatchDisposition.ack_all()


@pytest.mark.unit
def test_validate_topic_name_accepts_dotted_identifier() -> None:
    assert validate_topic_name("  events.telemetry.realtime ") == "events.telemetry.realtime"


@pytest.mark.unit
@pytest.mark.parametrize("bad_topic", ["", ".", "..", "bad/topic", "space topic", "a" * 250])
def test_validate_topic_name_rejects_invalid_strings(bad_topic: str) -> None:
    with pytest.raises(ValueError):
        validate_topic_name(bad_topic)


@pytest.mark.unit
def test_dlq_topic_for_appends_suffix_idempotently() -> None:
    assert dlq_topic_for("events.telemetry.realtime") == "events.telemetry.realtime.dlq"
    assert dlq_topic_for("events.telemetry.realtime.dlq") == "events.telemetry.realtime.dlq"


@pytest.mark.unit
def test_parse_broker_uri_splits_scheme_lowercase() -> None:
    res = parse_broker_uri("KAFKA://events.telemetry.realtime")
    assert res.is_ok
    assert res.unwrap() == ("kafka", "events.telemetry.realtime")


@pytest.mark.unit
@pytest.mark.parametrize(
    ("bad_uri", "expected_code"),
    [
        ("no-scheme-topic", "INVALID_BROKER_URI"),
        ("123bad://events.topic", "INVALID_BROKER_SCHEME"),
        ("kafka://bad/topic", "INVALID_TOPIC_NAME"),
    ],
)
def test_parse_broker_uri_rejects_malformed_inputs(bad_uri: str, expected_code: str) -> None:
    res = parse_broker_uri(bad_uri)
    assert res.is_err
    assert res.unwrap_err().code == expected_code


@pytest.mark.unit
def test_broker_registry_routes_multiple_schemes_dynamically() -> None:
    bus = InMemoryEventBus(num_partitions=4)
    registry = BrokerTransportRegistry(
        plugins=(
            InMemoryBrokerPlugin(bus),
            KafkaBrokerPlugin(bootstrap_servers="localhost:9092"),
        )
    )

    assert registry.registered_schemes == frozenset({"memory", "kafka"})
    assert isinstance(
        registry.build_publisher("memory://events.telemetry.realtime").unwrap(),
        InMemoryMessagePublisher,
    )
    assert isinstance(
        registry.build_publisher("kafka://events.telemetry.realtime").unwrap(),
        KafkaMessagePublisher,
    )
    assert isinstance(
        registry.build_consumer(
            source_uri="kafka://events.telemetry.realtime",
            group_id="telemetry-workers",
            handler=_ack_handler,
            max_batch_size=250,
            max_batch_wait_ms=100,
        ).unwrap(),
        KafkaBatchConsumer,
    )

    missing = registry.build_publisher("sqs://orders-events")
    assert missing.is_err
    assert missing.unwrap_err().code == "UNSUPPORTED_BROKER_SCHEME"

    registry.register(_ExternalSqsPlugin(bus))
    sqs_pub = registry.build_publisher("sqs://orders-events").unwrap()
    assert "sqs" in registry.registered_schemes
    sqs_cons = registry.build_consumer(
        source_uri="sqs://orders-events",
        group_id="sqs-workers",
        handler=_ack_handler,
        dlq_publisher=sqs_pub,
    ).unwrap()
    assert isinstance(sqs_cons, InMemoryBatchConsumer)


@pytest.mark.unit
def test_broker_registry_build_consumer_validates_inputs_eagerly() -> None:
    registry = BrokerTransportRegistry(plugins=(InMemoryBrokerPlugin(),))

    bad_group = registry.build_consumer(
        source_uri="memory://events.telemetry.realtime",
        group_id="  ",
        handler=_ack_handler,
    )
    assert bad_group.is_err
    assert bad_group.unwrap_err().code == "INVALID_CONSUMER_GROUP"

    bad_batch = registry.build_consumer(
        source_uri="memory://events.telemetry.realtime",
        group_id="g1",
        handler=_ack_handler,
        max_batch_size=0,
    )
    assert bad_batch.is_err
    assert bad_batch.unwrap_err().code == "INVALID_BATCH_SIZE"

    bad_dlq = registry.build_consumer(
        source_uri="memory://events.telemetry.realtime",
        group_id="g1",
        handler=_ack_handler,
        dlq_destination_uri="invalid-uri",
    )
    assert bad_dlq.is_err
    assert bad_dlq.unwrap_err().code == "INVALID_BROKER_URI"

    bad_scheme = registry.build_consumer(
        source_uri="amqp://events.telemetry.realtime",
        group_id="g1",
        handler=_ack_handler,
    )
    assert bad_scheme.is_err
    assert bad_scheme.unwrap_err().code == "UNSUPPORTED_BROKER_SCHEME"


@pytest.mark.unit
def test_broker_registry_rejects_duplicate_scheme() -> None:
    registry = BrokerTransportRegistry(plugins=(InMemoryBrokerPlugin(),))
    with pytest.raises(ValueError, match="already registered"):
        registry.register(InMemoryBrokerPlugin())
