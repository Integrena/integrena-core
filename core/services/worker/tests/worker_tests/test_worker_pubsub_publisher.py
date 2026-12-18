"""Unit tests for ConnectionBackedCommandMessagePublisher and Kafka OAuth2 token bridging."""

from __future__ import annotations

from collections.abc import Sequence
from typing import cast

import pytest

from config import RuntimeSettings
from pubsub import (
    ConnectionBrokerPool,
    KafkaSaslMechanism,
    KafkaSecurityProtocol,
    MessagePublisherPort,
    PublishReceipt,
    PubSubEnvelope,
)
from seedwork import DomainError, InternalError, Result, TransientError
from worker.dependencies import (
    ConnectionBackedCommandMessagePublisher,
    build_kafka_security_config,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_pubsub_command_message_publisher_publishes_with_filtered_headers() -> None:
    class _StubPub:
        def __init__(self) -> None:
            self.started = False
            self.closed = False
            self.published: list[tuple[str, PubSubEnvelope]] = []

        async def start(self) -> None:
            self.started = True

        async def publish(
            self, destination_uri: str, envelope: PubSubEnvelope
        ) -> Result[PublishReceipt, DomainError]:
            self.published.append((destination_uri, envelope))
            return Result.ok(
                PublishReceipt(
                    destination_uri=destination_uri,
                    topic="energy.hes.commands",
                    message_id="kafka-msg-1",
                    broker_ref="0:1",
                    partition=0,
                    offset=1,
                )
            )

        async def publish_batch(
            self, destination_uri: str, envelopes: Sequence[PubSubEnvelope]
        ) -> Result[tuple[PublishReceipt, ...], DomainError]:
            _ = (destination_uri, envelopes)
            return Result.ok(())

        async def flush(self) -> None:
            return None

        async def close(self) -> None:
            self.closed = True

    stub = _StubPub()
    adapter = ConnectionBackedCommandMessagePublisher(
        default_publisher=stub,
        broker_pool=ConnectionBrokerPool(),
    )
    assert stub.started is False
    res = await adapter.publish_json(
        topic="energy.hes.commands",
        key="M-1",
        payload_bytes=b'{"ok":true}',
        correlation_id="cor-1",
        headers={"x-correlation-id": "ignored", "x-custom": "kept"},
    )
    assert res.is_ok
    assert res.unwrap() == "kafka-msg-1"
    assert stub.started is True
    assert stub.published[0][0] == "kafka://energy.hes.commands"
    assert stub.published[0][1].headers == (("x-custom", "kept"),)
    await adapter.aclose()
    assert stub.closed is True


@pytest.mark.asyncio
@pytest.mark.unit
async def test_pubsub_command_message_publisher_preserves_event_type() -> None:
    class _StubPub:
        def __init__(self) -> None:
            self.started = 0
            self.closed = 0
            self.published: list[tuple[str, PubSubEnvelope]] = []
            self.fail = False

        async def start(self) -> None:
            self.started += 1

        async def close(self) -> None:
            self.closed += 1

        async def publish(
            self, destination_uri: str, envelope: PubSubEnvelope
        ) -> Result[PublishReceipt, DomainError]:
            if self.fail:
                return Result.fail(
                    TransientError(code="BROKER_DOWN", message="down", remediation_hint="retry")
                )
            self.published.append((destination_uri, envelope))
            return Result.ok(
                PublishReceipt(
                    destination_uri=destination_uri,
                    topic="mdm.callbacks",
                    message_id="msg-001",
                    broker_ref="0:1",
                    partition=0,
                    offset=1,
                )
            )

    stub = _StubPub()
    pub = ConnectionBackedCommandMessagePublisher(
        default_publisher=cast("MessagePublisherPort", stub),
        broker_pool=ConnectionBrokerPool(),
    )
    res = await pub.publish_json(
        topic="mdm.callbacks",
        key="batch-1",
        payload_bytes=b'{"ok":true}',
        correlation_id="cor-1",
        headers={"X-Custom": "val", "x-event-type": "ignored-reserved"},
        event_type="energy.mdm_command_callback",
    )
    assert res.is_ok and res.unwrap() == "msg-001"
    assert stub.started == 1
    uri, env = stub.published[0]
    assert uri == "kafka://mdm.callbacks"
    assert env.event_type == "energy.mdm_command_callback"
    assert dict(env.headers) == {"X-Custom": "val"}

    stub.fail = True
    err_res = await pub.publish_json(
        topic="kafka://mdm.callbacks",
        key="batch-2",
        payload_bytes=b'{"ok":false}',
    )
    assert err_res.is_err
    await pub.aclose()
    assert stub.closed == 1


@pytest.mark.unit
def test_build_kafka_security_config_parses_sasl_ssl() -> None:
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_INSTANCE_ID": "test-util",
            "INTEGRENA_ENV": "local",
            "INTEGRENA_DATABASE_URL": "postgresql+asyncpg://u:p@localhost:5432/db",
        }
    )
    cfg = build_kafka_security_config(
        settings,
        environ={
            "INTEGRENA_KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
            "INTEGRENA_KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
            "INTEGRENA_KAFKA_SASL_USERNAME": "svc_worker",
            "INTEGRENA_KAFKA_SASL_PASSWORD": "secret",
            "INTEGRENA_KAFKA_CA_FILE": "/etc/certs/ca.crt",
        },
    )
    assert cfg.protocol is KafkaSecurityProtocol.SASL_SSL
    assert cfg.sasl_mechanism is KafkaSaslMechanism.SCRAM_SHA_512
    assert cfg.sasl_username == "svc_worker"
    assert cfg.ca_file == "/etc/certs/ca.crt"


@pytest.mark.asyncio
@pytest.mark.unit
async def test_pubsub_command_message_publisher_returns_transient_error_on_start_failure() -> None:
    class _FailingStartPub:
        async def start(self) -> None:
            raise OSError("broker unreachable")

        async def close(self) -> None:
            return None

        async def publish(
            self, destination_uri: str, envelope: PubSubEnvelope
        ) -> Result[PublishReceipt, DomainError]:
            _ = (destination_uri, envelope)
            raise AssertionError("publish should not run when start fails")

    pub = ConnectionBackedCommandMessagePublisher(
        default_publisher=cast("MessagePublisherPort", _FailingStartPub()),
        broker_pool=ConnectionBrokerPool(),
    )
    res = await pub.publish_json(topic="mdm.callbacks", key="k1", payload_bytes=b'{"ok":true}')
    assert res.is_err
    assert res.unwrap_err().code == "BROKER_PUBLISHER_START_FAILED"


@pytest.mark.asyncio
@pytest.mark.unit
async def test_connection_backed_publisher_recovers_default_bus_after_fatal_error() -> None:
    class _RecoverableDefaultPub(MessagePublisherPort):
        def __init__(self, *, tag: str, fail_fatal: bool) -> None:
            self.tag = tag
            self.fail_fatal = fail_fatal
            self.closed = 0

        async def start(self) -> None:
            return None

        async def publish(
            self, destination_uri: str, envelope: PubSubEnvelope
        ) -> Result[PublishReceipt, DomainError]:
            _ = envelope
            if self.fail_fatal:
                return Result.fail(
                    InternalError(code="KAFKA_PRODUCER_FATAL", message="broker epoch fenced")
                )
            return Result.ok(
                PublishReceipt(
                    destination_uri=destination_uri,
                    topic="energy.hes.commands",
                    message_id=f"{self.tag}-ok",
                    broker_ref="0:1",
                )
            )

        async def publish_batch(
            self, destination_uri: str, envelopes: Sequence[PubSubEnvelope]
        ) -> Result[tuple[PublishReceipt, ...], DomainError]:
            _ = (destination_uri, envelopes)
            return Result.ok(())

        async def flush(self) -> None:
            return None

        async def close(self) -> None:
            self.closed += 1

    created: list[_RecoverableDefaultPub] = []

    def _factory() -> MessagePublisherPort:
        pub = _RecoverableDefaultPub(tag=f"default-{len(created) + 1}", fail_fatal=False)
        created.append(pub)
        return pub

    first_default = _RecoverableDefaultPub(tag="default-0", fail_fatal=True)
    publisher = ConnectionBackedCommandMessagePublisher(
        default_publisher=first_default,
        default_publisher_factory=_factory,
        broker_pool=ConnectionBrokerPool(),
    )
    err_res = await publisher.publish_json(
        topic="energy.hes.commands",
        key="M-1",
        payload_bytes=b"{}",
    )
    assert err_res.is_err
    assert isinstance(err_res.unwrap_err(), TransientError)
    assert err_res.unwrap_err().code == "BROKER_PUBLISH_FAILED"
    assert first_default.closed == 1

    ok_res = await publisher.publish_json(
        topic="energy.hes.commands",
        key="M-1",
        payload_bytes=b"{}",
    )
    assert ok_res.is_ok
    assert ok_res.unwrap() == "default-1-ok"
    assert len(created) == 1
    await publisher.aclose()
    assert created[0].closed == 1


@pytest.mark.asyncio
@pytest.mark.unit
async def test_connection_backed_publisher_fails_closed_after_aclose() -> None:
    factory_calls = 0

    class _SimplePub(MessagePublisherPort):
        def __init__(self) -> None:
            self.started = 0
            self.closed = 0

        async def start(self) -> None:
            self.started += 1

        async def publish(
            self, destination_uri: str, envelope: PubSubEnvelope
        ) -> Result[PublishReceipt, DomainError]:
            _ = (destination_uri, envelope)
            return Result.ok(
                PublishReceipt(
                    destination_uri="kafka://t",
                    topic="t",
                    message_id="m1",
                    broker_ref="0:1",
                )
            )

        async def publish_batch(
            self, destination_uri: str, envelopes: Sequence[PubSubEnvelope]
        ) -> Result[tuple[PublishReceipt, ...], DomainError]:
            _ = (destination_uri, envelopes)
            return Result.ok(())

        async def flush(self) -> None:
            return None

        async def close(self) -> None:
            self.closed += 1

    def _factory() -> MessagePublisherPort:
        nonlocal factory_calls
        factory_calls += 1
        return _SimplePub()

    initial_pub = _SimplePub()
    publisher = ConnectionBackedCommandMessagePublisher(
        default_publisher=initial_pub,
        default_publisher_factory=_factory,
        broker_pool=ConnectionBrokerPool(),
    )
    await publisher.aclose()
    res = await publisher.publish_json(topic="t", key="k", payload_bytes=b"{}")
    assert res.is_err
    assert isinstance(res.unwrap_err(), TransientError)
    assert res.unwrap_err().code == "BROKER_POOL_CLOSED"
    assert initial_pub.started == 0

    await publisher._reset_default_publisher(initial_pub)
    assert factory_calls == 0
