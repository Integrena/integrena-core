"""Unit tests for Pub/Sub domain models, librdkafka TLS/SASL/OAuth configs, and PubSubEnvelope."""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime
from types import MappingProxyType

import pytest

from pubsub import (
    BatchDisposition,
    ConsumerVerdict,
    KafkaAcks,
    KafkaCompressionType,
    KafkaConsumerConfig,
    KafkaProducerConfig,
    KafkaSaslMechanism,
    KafkaSecurityConfig,
    KafkaSecurityProtocol,
    OAuthBearerToken,
    PubSubEnvelope,
    ReceivedMessage,
    build_dlq_envelope,
)
from pubsub.adapters.kafka import build_librdkafka_security_config
from pubsub.adapters.kafka._auth import _build_sync_oauth_cb


class _StaticOAuthProvider:
    def __init__(self, *, expires_in_seconds: float = 600.0) -> None:
        self._expires_in_seconds = expires_in_seconds

    async def token(self) -> OAuthBearerToken:
        return OAuthBearerToken(
            access_token="oauth-bearer-token-xyz",
            expires_at_epoch=time.time() + self._expires_in_seconds,
        )


class _FailingOAuthProvider:
    async def token(self) -> OAuthBearerToken:
        raise RuntimeError("vault unreachable bearer secret_token_999")


@pytest.mark.unit
def test_kafka_security_config_builds_librdkafka_tls_scram_config() -> None:
    sec_custom_ca = KafkaSecurityConfig(
        protocol=KafkaSecurityProtocol.SASL_SSL,
        sasl_mechanism=KafkaSaslMechanism.SCRAM_SHA_512,
        sasl_username="broker-user",
        sasl_password="broker-secret-password",
        ca_file="/etc/certs/ca.pem",
        cert_file="/etc/certs/client.pem",
        key_file="/etc/certs/client.key",
        key_password="key-secret-password",
    )
    rendered = repr(sec_custom_ca)
    assert "broker-secret-password" not in rendered
    assert "key-secret-password" not in rendered

    cfg = build_librdkafka_security_config(sec_custom_ca)
    assert cfg["security.protocol"] == "SASL_SSL"
    assert cfg["sasl.mechanisms"] == "SCRAM-SHA-512"
    assert cfg["sasl.username"] == "broker-user"
    assert cfg["ssl.ca.location"] == "/etc/certs/ca.pem"
    assert cfg["ssl.certificate.location"] == "/etc/certs/client.pem"
    assert cfg["ssl.key.location"] == "/etc/certs/client.key"
    assert cfg["ssl.key.password"] == "key-secret-password"
    assert cfg["ssl.endpoint.identification.algorithm"] == "https"
    assert cfg["enable.ssl.certificate.verification"] is True


@pytest.mark.unit
def test_kafka_security_config_rejects_invalid_combinations() -> None:
    with pytest.raises(ValueError, match="sasl_mechanism is required"):
        KafkaSecurityConfig(protocol=KafkaSecurityProtocol.SASL_SSL)
    with pytest.raises(ValueError, match="sasl_username and sasl_password"):
        KafkaSecurityConfig(
            protocol=KafkaSecurityProtocol.SASL_SSL,
            sasl_mechanism=KafkaSaslMechanism.PLAIN,
        )
    with pytest.raises(ValueError, match="SASL options cannot be set"):
        KafkaSecurityConfig(
            protocol=KafkaSecurityProtocol.PLAINTEXT,
            sasl_mechanism=KafkaSaslMechanism.PLAIN,
        )
    with pytest.raises(ValueError, match="cert_file and key_file"):
        KafkaSecurityConfig(protocol=KafkaSecurityProtocol.SSL, cert_file="/tmp/a.pem")
    with pytest.raises(ValueError, match="TLS options"):
        KafkaSecurityConfig(protocol=KafkaSecurityProtocol.PLAINTEXT, ca_file="/tmp/ca.pem")
    with pytest.raises(ValueError, match="key_password"):
        KafkaSecurityConfig(protocol=KafkaSecurityProtocol.SSL, key_password="secret")


@pytest.mark.unit
def test_kafka_oauthbearer_callback_honors_token_expiry_with_skew() -> None:
    sec = KafkaSecurityConfig(
        protocol=KafkaSecurityProtocol.SASL_SSL,
        sasl_mechanism=KafkaSaslMechanism.OAUTHBEARER,
    )
    with pytest.raises(ValueError, match="oauth_token_provider is required"):
        build_librdkafka_security_config(sec)

    before = time.time()
    provider = _StaticOAuthProvider(expires_in_seconds=600.0)
    cfg = build_librdkafka_security_config(sec, oauth_token_provider=provider)
    assert callable(cfg["oauth_cb"])
    cb = _build_sync_oauth_cb(provider)
    token, expiry = cb("")
    assert token == "oauth-bearer-token-xyz"
    assert before + 550.0 <= expiry <= before + 580.0


@pytest.mark.unit
def test_kafka_oauthbearer_callback_scrubs_provider_errors() -> None:
    sec = KafkaSecurityConfig(
        protocol=KafkaSecurityProtocol.SASL_SSL,
        sasl_mechanism=KafkaSaslMechanism.OAUTHBEARER,
    )
    provider = _FailingOAuthProvider()
    cfg = build_librdkafka_security_config(sec, oauth_token_provider=provider)
    assert callable(cfg["oauth_cb"])
    cb = _build_sync_oauth_cb(provider)
    with pytest.raises(RuntimeError) as exc_info:
        cb("")
    assert "secret_token_999" not in str(exc_info.value)


@pytest.mark.unit
def test_kafka_configs_enforce_invariants() -> None:
    valid_prod = KafkaProducerConfig(
        bootstrap_servers="b:9092",
        acks=KafkaAcks.ALL,
        compression_type=KafkaCompressionType.ZSTD,
        delivery_timeout_ms=60_000,
    )
    assert valid_prod.compression_type == KafkaCompressionType.ZSTD

    with pytest.raises(ValueError, match="bootstrap_servers"):
        KafkaProducerConfig(bootstrap_servers="   ")
    with pytest.raises(ValueError, match="enable_idempotence"):
        KafkaProducerConfig(bootstrap_servers="b:9092", acks="1", enable_idempotence=True)
    with pytest.raises(ValueError, match="compression_type"):
        KafkaProducerConfig(bootstrap_servers="b:9092", compression_type="bzip2")
    with pytest.raises(ValueError, match="delivery_timeout_ms"):
        KafkaProducerConfig(
            bootstrap_servers="b:9092",
            request_timeout_ms=30_000,
            delivery_timeout_ms=10_000,
        )
    with pytest.raises(ValueError, match="group_id"):
        KafkaConsumerConfig(bootstrap_servers="b:9092", group_id=" ")
    with pytest.raises(ValueError, match="max_batch_size"):
        KafkaConsumerConfig(bootstrap_servers="b:9092", group_id="g1", max_batch_size=0)
    with pytest.raises(ValueError, match="max_poll_interval_ms"):
        KafkaConsumerConfig(
            bootstrap_servers="b:9092",
            group_id="g1",
            session_timeout_ms=30_000,
            max_poll_interval_ms=10_000,
        )


@pytest.mark.unit
def test_pubsub_envelope_validation_prevents_canonical_header_spoofing() -> None:
    empty_type = PubSubEnvelope.create(event_type=" ", payload_bytes=b"{}")
    assert empty_type.is_err
    assert empty_type.unwrap_err().code == "INVALID_PUBSUB_EVENT_TYPE"

    oversized = PubSubEnvelope.create(
        event_type="telemetry.recorded",
        payload_bytes=b"x" * 100,
        max_payload_bytes=10,
    )
    assert oversized.is_err
    assert oversized.unwrap_err().code == "PUBSUB_PAYLOAD_TOO_LARGE"

    naive = PubSubEnvelope.create(
        event_type="telemetry.recorded",
        payload_bytes=b"{}",
        produced_at_utc=datetime(2026, 1, 1, 0, 0, 0),
    )
    assert naive.is_err
    assert naive.unwrap_err().code == "NAIVE_TIMESTAMP"

    ok = PubSubEnvelope.create(
        event_type="telemetry.recorded",
        payload_bytes=b'{"id":"1"}',
        partition_key="P1",
        correlation_id="corr-real",
        schema_id="schema-v1",
        headers={
            "X-Event-Type": "spoofed.type",
            "X-Correlation-Id": "spoofed-corr",
            "x-source": "gateway-1",
        },
    ).unwrap()
    wire = ok.to_wire_headers()
    assert wire["x-event-type"] == "telemetry.recorded"
    assert wire["x-correlation-id"] == "corr-real"
    assert wire["x-schema-id"] == "schema-v1"
    assert wire["x-source"] == "gateway-1"
    assert "X-Event-Type" not in wire
    assert "X-Correlation-Id" not in wire
    assert len(ok.payload_sha256) == 64


@pytest.mark.unit
def test_received_message_wraps_headers_in_immutable_proxy() -> None:
    msg = ReceivedMessage(
        topic="events.telemetry.realtime",
        ack_token="2:42",
        key="K1",
        payload_bytes=b"{}",
        headers={"x-trace": "t1"},
        timestamp_utc=datetime(2026, 1, 1, tzinfo=UTC),
        message_id="events.telemetry.realtime:2:42",
        partition=2,
        offset=42,
    )
    assert isinstance(msg.headers, MappingProxyType)
    assert msg.headers["x-trace"] == "t1"
    assert msg.ack_token == "2:42"


@pytest.mark.unit
def test_received_message_rejects_blank_ack_token() -> None:
    with pytest.raises(ValueError, match="ack_token"):
        ReceivedMessage(
            topic="events.telemetry.realtime",
            ack_token="   ",
            key=None,
            payload_bytes=b"{}",
            headers={},
            timestamp_utc=datetime(2026, 1, 1, tzinfo=UTC),
            message_id="events.telemetry.realtime:0:0",
        )


@pytest.mark.unit
def test_batch_disposition_verdict_for_resolves_overrides() -> None:
    ts = datetime(2026, 1, 1, tzinfo=UTC)
    m42 = ReceivedMessage(
        topic="events.telemetry.realtime",
        ack_token="2:42",
        key="K1",
        payload_bytes=b"{}",
        headers={},
        timestamp_utc=ts,
        message_id="events.telemetry.realtime:2:42",
        partition=2,
        offset=42,
    )
    m43 = ReceivedMessage(
        topic="events.telemetry.realtime",
        ack_token="amqp:ch1:43",
        key="K2",
        payload_bytes=b"{}",
        headers={},
        timestamp_utc=ts,
        message_id="events.telemetry.realtime:amqp:ch1:43",
    )
    disp = BatchDisposition.with_overrides(
        default_verdict=ConsumerVerdict.ACK,
        overrides={"2:42": ConsumerVerdict.REJECT},
    )
    assert disp.verdict_for(m42) is ConsumerVerdict.REJECT
    assert disp.verdict_for(m43) is ConsumerVerdict.ACK


@pytest.mark.unit
def test_batch_disposition_rejects_blank_override_token() -> None:
    with pytest.raises(ValueError, match="non-empty"):
        BatchDisposition.with_overrides(overrides={"  ": ConsumerVerdict.REJECT})


@pytest.mark.unit
def test_batch_disposition_rejects_duplicate_override_tokens() -> None:
    with pytest.raises(ValueError, match="Duplicate"):
        BatchDisposition(
            overrides=(
                ("0:1", ConsumerVerdict.REJECT),
                (" 0:1 ", ConsumerVerdict.NACK),
            )
        )


@pytest.mark.unit
def test_batch_disposition_normalizes_stripped_override_keys() -> None:
    d1 = BatchDisposition(overrides=((" 0:1 ", ConsumerVerdict.REJECT),))
    d2 = BatchDisposition(overrides=(("0:1", ConsumerVerdict.REJECT),))
    assert d1 == d2
    assert hash(d1) == hash(d2)


@pytest.mark.unit
async def test_kafka_oauthbearer_callback_rejects_same_loop_thread() -> None:
    loop = asyncio.get_running_loop()
    cb = _build_sync_oauth_cb(_StaticOAuthProvider(expires_in_seconds=600.0), event_loop=loop)
    with pytest.raises(RuntimeError, match="active event loop thread"):
        cb(None)


@pytest.mark.unit
def test_kafka_oauthbearer_callback_rejects_closed_event_loop() -> None:
    closed_loop = asyncio.new_event_loop()
    closed_loop.close()
    cb = _build_sync_oauth_cb(
        _StaticOAuthProvider(expires_in_seconds=600.0),
        event_loop=closed_loop,
    )
    with pytest.raises(RuntimeError, match="closed or not running"):
        cb(None)


@pytest.mark.unit
async def test_kafka_oauthbearer_callback_bridges_live_running_loop_from_worker_thread() -> None:
    loop = asyncio.get_running_loop()
    cb = _build_sync_oauth_cb(_StaticOAuthProvider(expires_in_seconds=600.0), event_loop=loop)
    tok, expiry = await asyncio.to_thread(cb, None)
    assert tok == "oauth-bearer-token-xyz"
    assert expiry > time.time()

    expired_cb = _build_sync_oauth_cb(
        _StaticOAuthProvider(expires_in_seconds=-5.0), event_loop=loop
    )
    with pytest.raises(RuntimeError, match="already-expired"):
        await asyncio.to_thread(expired_cb, None)


@pytest.mark.unit
def test_build_dlq_envelope_strips_spoofed_mixed_case_dlq_headers() -> None:
    msg = ReceivedMessage(
        topic="events.real",
        ack_token="1:7",
        key="K1",
        payload_bytes=b"bad",
        headers={
            "X-DLQ-Source-Topic": "spoofed.topic",
            "X-DLQ-Source-Ack-Token": "spoofed-token",
            "x-event-type": "events.bad",
            "x-custom": "keep-me",
        },
        timestamp_utc=datetime(2026, 1, 1, tzinfo=UTC),
        message_id="events.real:1:7",
        partition=1,
        offset=7,
    )
    env = build_dlq_envelope(msg).unwrap()
    wire = env.to_wire_headers()
    assert wire["x-dlq-source-topic"] == "events.real"
    assert wire["x-dlq-source-ack-token"] == "1:7"
    assert wire["x-dlq-source-partition"] == "1"
    assert wire["x-dlq-source-offset"] == "7"
    assert "X-DLQ-Source-Topic" not in wire
    assert "X-DLQ-Source-Ack-Token" not in wire
    assert wire["x-custom"] == "keep-me"


@pytest.mark.unit
def test_build_dlq_envelope_omits_kafka_coordinates_for_non_kafka_broker() -> None:
    msg = ReceivedMessage(
        topic="events.amqp",
        ack_token="amqp:ch2:99",
        key="K1",
        payload_bytes=b"bad",
        headers={"x-event-type": "events.bad"},
        timestamp_utc=datetime(2026, 1, 1, tzinfo=UTC),
        message_id="events.amqp:amqp:ch2:99",
    )
    env = build_dlq_envelope(msg).unwrap()
    wire = env.to_wire_headers()
    assert wire["x-dlq-source-ack-token"] == "amqp:ch2:99"
    assert "x-dlq-source-partition" not in wire
    assert "x-dlq-source-offset" not in wire
