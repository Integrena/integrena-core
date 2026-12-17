"""Pure broker-agnostic Pub/Sub domain models, Kafka security configs, and O(1) batch verdicts."""

from __future__ import annotations

import hashlib
import math
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from types import MappingProxyType

from seedwork import (
    DOMAIN_EVENT_ID_PREFIX,
    DomainError,
    PayloadTooLargeError,
    Result,
    ValidationError,
    generate_id,
)

DEFAULT_MAX_PUBSUB_PAYLOAD_BYTES = 2 * 1024 * 1024  # 2 MiB (matches Claim-Check ceiling)
KAFKA_WIRE_FRAMING_HEADROOM_BYTES = 64 * 1024  # 64 KiB headroom for keys, headers, RecordBatch

_RESERVED_CANONICAL_HEADERS: frozenset[str] = frozenset(
    {
        "x-event-id",
        "x-event-type",
        "x-produced-at-utc",
        "x-correlation-id",
        "x-schema-id",
    }
)
_RESERVED_DLQ_HEADERS: frozenset[str] = frozenset(
    {
        "x-dlq-source-topic",
        "x-dlq-source-ack-token",
        "x-dlq-source-partition",
        "x-dlq-source-offset",
        "x-dlq-original-event-id",
        "x-dlq-original-produced-at-utc",
    }
)


class BrokerScheme(StrEnum):
    """Core built-in URI schemes supported by pubsub (cloud-SDK-free)."""

    KAFKA = "kafka"
    MEMORY = "memory"


class ConsumerVerdict(StrEnum):
    """Per-message disposition returned by a BatchMessageHandler."""

    ACK = "ACK"
    NACK = "NACK"
    REJECT = "REJECT"


class KafkaSecurityProtocol(StrEnum):
    """Standard Apache Kafka wire-protocol transport security modes."""

    PLAINTEXT = "PLAINTEXT"
    SSL = "SSL"
    SASL_PLAINTEXT = "SASL_PLAINTEXT"
    SASL_SSL = "SASL_SSL"


class KafkaSaslMechanism(StrEnum):
    """Standard SASL auth mechanisms covering AWS MSK, Azure Event Hubs, GCP Kafka, Confluent, Strimzi."""

    PLAIN = "PLAIN"
    SCRAM_SHA_256 = "SCRAM-SHA-256"
    SCRAM_SHA_512 = "SCRAM-SHA-512"
    OAUTHBEARER = "OAUTHBEARER"


class KafkaCompressionType(StrEnum):
    """Supported librdkafka wire compression codecs."""

    NONE = "none"
    GZIP = "gzip"
    SNAPPY = "snappy"
    LZ4 = "lz4"
    ZSTD = "zstd"


class KafkaAcks(StrEnum):
    """Supported librdkafka producer acknowledgment durability modes."""

    ALL = "all"
    MINUS_ONE = "-1"
    LEADER = "1"
    NONE = "0"


class KafkaAutoOffsetReset(StrEnum):
    """Supported consumer offset reset strategies when no committed offset exists."""

    EARLIEST = "earliest"
    LATEST = "latest"


@dataclass(frozen=True)
class OAuthBearerToken:
    """Validated OAUTHBEARER token + absolute Unix epoch expiration returned by OAuthTokenProviderPort."""

    access_token: str = field(repr=False)
    expires_at_epoch: float

    def __post_init__(self) -> None:
        cleaned = self.access_token.strip()
        if not cleaned:
            raise ValueError("OAuthBearerToken.access_token must be non-empty")
        if (
            isinstance(self.expires_at_epoch, bool)
            or not math.isfinite(self.expires_at_epoch)
            or self.expires_at_epoch <= 0.0
        ):
            raise ValueError(
                "OAuthBearerToken.expires_at_epoch must be a positive finite Unix epoch"
            )
        object.__setattr__(self, "access_token", cleaned)


def _clean_optional_path(value: str | None, *, field_name: str) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} cannot be blank whitespace")
    return cleaned


@dataclass(frozen=True)
class KafkaSecurityConfig:
    """Validated TLS/mTLS + SASL configuration for open Kafka wire protocol endpoints."""

    protocol: KafkaSecurityProtocol = KafkaSecurityProtocol.PLAINTEXT
    sasl_mechanism: KafkaSaslMechanism | None = None
    sasl_username: str | None = None
    sasl_password: str | None = field(default=None, repr=False)
    ca_file: str | None = None
    cert_file: str | None = None
    key_file: str | None = None
    key_password: str | None = field(default=None, repr=False)
    check_hostname: bool = True

    def __post_init__(self) -> None:
        ca = _clean_optional_path(self.ca_file, field_name="ca_file")
        cert = _clean_optional_path(self.cert_file, field_name="cert_file")
        key = _clean_optional_path(self.key_file, field_name="key_file")
        key_pw = self.key_password
        if key_pw is not None and not key_pw.strip():
            raise ValueError("key_password cannot be blank whitespace")

        uses_tls = self.protocol in (KafkaSecurityProtocol.SSL, KafkaSecurityProtocol.SASL_SSL)
        uses_sasl = self.protocol in (
            KafkaSecurityProtocol.SASL_PLAINTEXT,
            KafkaSecurityProtocol.SASL_SSL,
        )

        if not uses_tls and (
            ca is not None
            or cert is not None
            or key is not None
            or key_pw is not None
            or not self.check_hostname
        ):
            raise ValueError(
                f"TLS options (ca_file/cert_file/key_file/check_hostname=False) cannot be set for {self.protocol.value}"
            )
        if bool(cert) != bool(key):
            raise ValueError("cert_file and key_file must both be provided for mTLS")
        if key_pw is not None and key is None:
            raise ValueError("key_password requires key_file to be set")

        if uses_sasl:
            if self.sasl_mechanism is None:
                raise ValueError(f"sasl_mechanism is required for {self.protocol.value}")
            if self.sasl_mechanism is KafkaSaslMechanism.OAUTHBEARER:
                if self.sasl_username is not None or self.sasl_password is not None:
                    raise ValueError(
                        "sasl_username and sasl_password must not be set for OAUTHBEARER"
                    )
            elif not (self.sasl_username or "").strip() or not (self.sasl_password or "").strip():
                raise ValueError(
                    f"sasl_username and sasl_password are required for {self.sasl_mechanism.value}"
                )
        elif (
            self.sasl_mechanism is not None
            or self.sasl_username is not None
            or self.sasl_password is not None
        ):
            raise ValueError(f"SASL options cannot be set for {self.protocol.value}")

        object.__setattr__(self, "ca_file", ca)
        object.__setattr__(self, "cert_file", cert)
        object.__setattr__(self, "key_file", key)
        object.__setattr__(self, "key_password", key_pw)


@dataclass(frozen=True)
class KafkaProducerConfig:
    """Validated producer configuration for high-throughput pipelined librdkafka publishing."""

    bootstrap_servers: str
    client_id: str = "pubsub-producer"
    acks: str = KafkaAcks.ALL.value
    compression_type: str = KafkaCompressionType.GZIP.value
    linger_ms: int = 10
    max_request_size: int = DEFAULT_MAX_PUBSUB_PAYLOAD_BYTES
    request_timeout_ms: int = 30_000
    delivery_timeout_ms: int = 60_000
    enable_idempotence: bool = True
    security: KafkaSecurityConfig = field(default_factory=KafkaSecurityConfig)

    def __post_init__(self) -> None:
        servers = self.bootstrap_servers.strip()
        cid = self.client_id.strip()
        if not servers:
            raise ValueError("bootstrap_servers must be non-empty")
        if not cid:
            raise ValueError("client_id must be non-empty")
        try:
            norm_acks = KafkaAcks(self.acks.strip().lower()).value
        except ValueError as exc:
            raise ValueError(f"Unsupported Kafka acks setting: '{self.acks}'") from exc
        try:
            norm_comp = KafkaCompressionType(self.compression_type.strip().lower()).value
        except ValueError as exc:
            raise ValueError(
                f"Unsupported Kafka compression_type: '{self.compression_type}'"
            ) from exc
        if isinstance(self.linger_ms, bool) or self.linger_ms < 0:
            raise ValueError("linger_ms must be non-negative")
        if isinstance(self.max_request_size, bool) or self.max_request_size <= 0:
            raise ValueError("max_request_size must be positive")
        if isinstance(self.request_timeout_ms, bool) or self.request_timeout_ms <= 0:
            raise ValueError("request_timeout_ms must be positive")
        if (
            isinstance(self.delivery_timeout_ms, bool)
            or self.delivery_timeout_ms < self.request_timeout_ms
        ):
            raise ValueError("delivery_timeout_ms must be >= request_timeout_ms")
        if self.enable_idempotence and norm_acks not in (
            KafkaAcks.ALL.value,
            KafkaAcks.MINUS_ONE.value,
        ):
            raise ValueError("enable_idempotence=True requires acks='all' or '-1'")

        object.__setattr__(self, "bootstrap_servers", servers)
        object.__setattr__(self, "client_id", cid)
        object.__setattr__(self, "acks", norm_acks)
        object.__setattr__(self, "compression_type", norm_comp)


@dataclass(frozen=True)
class KafkaConsumerConfig:
    """Validated micro-batch consumer configuration with manual commits and fail-closed DLQ."""

    bootstrap_servers: str
    group_id: str
    client_id: str = "pubsub-consumer"
    auto_offset_reset: str = KafkaAutoOffsetReset.EARLIEST.value
    max_batch_size: int = 1000
    max_batch_wait_ms: int = 200
    session_timeout_ms: int = 30_000
    max_poll_interval_ms: int = 300_000
    dlq_destination_uri: str | None = None
    security: KafkaSecurityConfig = field(default_factory=KafkaSecurityConfig)

    def __post_init__(self) -> None:
        servers = self.bootstrap_servers.strip()
        gid = self.group_id.strip()
        cid = self.client_id.strip()
        if not servers:
            raise ValueError("bootstrap_servers must be non-empty")
        if not gid:
            raise ValueError("group_id must be non-empty")
        if not cid:
            raise ValueError("client_id must be non-empty")
        try:
            norm_reset = KafkaAutoOffsetReset(self.auto_offset_reset.strip().lower()).value
        except ValueError as exc:
            raise ValueError("auto_offset_reset must be 'earliest' or 'latest'") from exc
        if (
            isinstance(self.max_batch_size, bool)
            or self.max_batch_size <= 0
            or self.max_batch_size > 10_000
        ):
            raise ValueError("max_batch_size must be between 1 and 10000")
        if isinstance(self.max_batch_wait_ms, bool) or self.max_batch_wait_ms <= 0:
            raise ValueError("max_batch_wait_ms must be positive")
        if (
            isinstance(self.session_timeout_ms, bool)
            or isinstance(self.max_poll_interval_ms, bool)
            or self.session_timeout_ms <= 0
            or self.max_poll_interval_ms <= 0
        ):
            raise ValueError("session_timeout_ms and max_poll_interval_ms must be positive")
        if self.max_poll_interval_ms < self.session_timeout_ms:
            raise ValueError("max_poll_interval_ms must be >= session_timeout_ms")
        if self.max_batch_wait_ms >= self.max_poll_interval_ms:
            raise ValueError("max_batch_wait_ms must be < max_poll_interval_ms")
        dlq_uri = _clean_optional_path(self.dlq_destination_uri, field_name="dlq_destination_uri")

        object.__setattr__(self, "bootstrap_servers", servers)
        object.__setattr__(self, "group_id", gid)
        object.__setattr__(self, "client_id", cid)
        object.__setattr__(self, "auto_offset_reset", norm_reset)
        object.__setattr__(self, "dlq_destination_uri", dlq_uri)


@dataclass(frozen=True)
class PubSubEnvelope:
    """Broker-agnostic immutable message envelope carrying bytes, partition key, and metadata."""

    event_id: str
    event_type: str
    payload_bytes: bytes
    partition_key: str | None = None
    correlation_id: str | None = None
    schema_id: str | None = None
    headers: tuple[tuple[str, str], ...] = ()
    produced_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))

    def __post_init__(self) -> None:
        clean_id = self.event_id.strip()
        if not clean_id:
            raise ValueError("PubSubEnvelope.event_id must be non-empty")
        clean_type = self.event_type.strip()
        if not clean_type:
            raise ValueError("PubSubEnvelope.event_type must be non-empty")
        if self.produced_at_utc.tzinfo is None or self.produced_at_utc.utcoffset() is None:
            raise ValueError("PubSubEnvelope.produced_at_utc must be timezone-aware UTC")
        object.__setattr__(self, "event_id", clean_id)
        object.__setattr__(self, "event_type", clean_type)
        object.__setattr__(self, "produced_at_utc", self.produced_at_utc.astimezone(UTC))

    @classmethod
    def create(
        cls,
        *,
        event_type: str,
        payload_bytes: bytes,
        partition_key: str | None = None,
        correlation_id: str | None = None,
        schema_id: str | None = None,
        headers: Mapping[str, str] | None = None,
        event_id: str | None = None,
        produced_at_utc: datetime | None = None,
        max_payload_bytes: int = DEFAULT_MAX_PUBSUB_PAYLOAD_BYTES,
    ) -> Result[PubSubEnvelope, DomainError]:
        if isinstance(max_payload_bytes, bool) or max_payload_bytes <= 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_MAX_PAYLOAD_BYTES",
                    message="max_payload_bytes must be a positive integer.",
                    remediation_hint="Set max_payload_bytes to a positive byte limit (default 2 MiB).",
                )
            )
        clean_type = event_type.strip()
        if not clean_type:
            return Result.fail(
                ValidationError(
                    code="INVALID_PUBSUB_EVENT_TYPE",
                    message="PubSubEnvelope.event_type must be non-empty.",
                    remediation_hint="Provide a dot-delimited event_type such as 'events.record.created'.",
                )
            )
        if len(payload_bytes) > max_payload_bytes:
            return Result.fail(
                PayloadTooLargeError(
                    code="PUBSUB_PAYLOAD_TOO_LARGE",
                    message=(
                        f"PubSubEnvelope payload ({len(payload_bytes)} bytes) exceeds "
                        f"limit ({max_payload_bytes} bytes)."
                    ),
                    remediation_hint="Route large payloads via Claim-Check storage and publish the URI reference.",
                )
            )
        ts = produced_at_utc if produced_at_utc is not None else datetime.now(UTC)
        if ts.tzinfo is None or ts.utcoffset() is None:
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="produced_at_utc must be timezone-aware UTC.",
                    remediation_hint="Pass datetime.now(UTC) or an explicit timezone-aware datetime.",
                )
            )
        normalized_headers = tuple((k.strip(), v) for k, v in (headers or {}).items() if k.strip())
        return Result.ok(
            cls(
                event_id=(event_id or "").strip() or generate_id(DOMAIN_EVENT_ID_PREFIX),
                event_type=clean_type,
                payload_bytes=payload_bytes,
                partition_key=partition_key.strip()
                if partition_key and partition_key.strip()
                else None,
                correlation_id=(
                    correlation_id.strip() if correlation_id and correlation_id.strip() else None
                ),
                schema_id=schema_id.strip() if schema_id and schema_id.strip() else None,
                headers=normalized_headers,
                produced_at_utc=ts.astimezone(UTC),
            )
        )

    @property
    def payload_sha256(self) -> str:
        return hashlib.sha256(self.payload_bytes).hexdigest()

    def to_wire_headers(self) -> dict[str, str]:
        """Materialize canonical transport headers while blocking case-insensitive canonical spoofing."""
        wire: dict[str, str] = {
            k: v for k, v in self.headers if k.lower() not in _RESERVED_CANONICAL_HEADERS
        }
        wire["x-event-id"] = self.event_id
        wire["x-event-type"] = self.event_type
        wire["x-produced-at-utc"] = self.produced_at_utc.isoformat()
        if self.correlation_id is not None:
            wire["x-correlation-id"] = self.correlation_id
        if self.schema_id is not None:
            wire["x-schema-id"] = self.schema_id
        return wire


@dataclass(frozen=True)
class PublishReceipt:
    """Broker-agnostic confirmation returned after durable message publication."""

    destination_uri: str
    topic: str
    message_id: str
    broker_ref: str
    partition: int | None = None
    offset: int | None = None

    def __post_init__(self) -> None:
        clean_dest = self.destination_uri.strip()
        clean_topic = self.topic.strip()
        clean_msg_id = self.message_id.strip()
        clean_ref = self.broker_ref.strip()
        if not clean_dest:
            raise ValueError("PublishReceipt.destination_uri must be non-empty")
        if not clean_topic:
            raise ValueError("PublishReceipt.topic must be non-empty")
        if not clean_msg_id:
            raise ValueError("PublishReceipt.message_id must be non-empty")
        if not clean_ref:
            raise ValueError("PublishReceipt.broker_ref must be non-empty")
        object.__setattr__(self, "destination_uri", clean_dest)
        object.__setattr__(self, "topic", clean_topic)
        object.__setattr__(self, "message_id", clean_msg_id)
        object.__setattr__(self, "broker_ref", clean_ref)


@dataclass(frozen=True)
class ReceivedMessage:
    """Broker-agnostic immutable message delivered to a BatchMessageHandler."""

    topic: str
    ack_token: str
    key: str | None
    payload_bytes: bytes
    headers: Mapping[str, str]
    timestamp_utc: datetime
    message_id: str
    partition: int | None = None
    offset: int | None = None

    def __post_init__(self) -> None:
        clean_topic = self.topic.strip()
        clean_token = self.ack_token.strip()
        clean_msg_id = self.message_id.strip()
        if not clean_topic:
            raise ValueError("ReceivedMessage.topic must be non-empty")
        if not clean_token:
            raise ValueError("ReceivedMessage.ack_token must be non-empty")
        if not clean_msg_id:
            raise ValueError("ReceivedMessage.message_id must be non-empty")
        object.__setattr__(self, "topic", clean_topic)
        object.__setattr__(self, "ack_token", clean_token)
        object.__setattr__(self, "message_id", clean_msg_id)
        if not isinstance(self.headers, MappingProxyType):
            object.__setattr__(self, "headers", MappingProxyType(dict(self.headers)))


@dataclass(frozen=True)
class BatchDisposition:
    """Per-message or uniform batch disposition with O(1) opaque ack_token lookup."""

    default_verdict: ConsumerVerdict = ConsumerVerdict.ACK
    overrides: tuple[tuple[str, ConsumerVerdict], ...] = ()
    _override_index: Mapping[str, ConsumerVerdict] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        indexed: dict[str, ConsumerVerdict] = {}
        for token, verdict in self.overrides:
            clean = token.strip()
            if not clean:
                raise ValueError("BatchDisposition override ack_token must be non-empty")
            if clean in indexed:
                raise ValueError(f"Duplicate BatchDisposition override for ack_token '{clean}'")
            indexed[clean] = verdict
        object.__setattr__(self, "overrides", tuple(indexed.items()))
        object.__setattr__(self, "_override_index", MappingProxyType(indexed))

    @classmethod
    def ack_all(cls) -> BatchDisposition:
        return cls(default_verdict=ConsumerVerdict.ACK)

    @classmethod
    def nack_all(cls) -> BatchDisposition:
        return cls(default_verdict=ConsumerVerdict.NACK)

    @classmethod
    def reject_all(cls) -> BatchDisposition:
        return cls(default_verdict=ConsumerVerdict.REJECT)

    @classmethod
    def with_overrides(
        cls,
        *,
        default_verdict: ConsumerVerdict = ConsumerVerdict.ACK,
        overrides: Mapping[str, ConsumerVerdict],
    ) -> BatchDisposition:
        return cls(
            default_verdict=default_verdict,
            overrides=tuple(overrides.items()),
        )

    def verdict_for(self, msg: ReceivedMessage) -> ConsumerVerdict:
        return self._override_index.get(msg.ack_token, self.default_verdict)


def build_dlq_envelope(msg: ReceivedMessage) -> Result[PubSubEnvelope, DomainError]:
    """Build a tamper-resistant DLQ PubSubEnvelope preserving original payload and provenance."""
    event_type = (msg.headers.get("x-event-type") or "").strip() or "dlq.rejected"
    dlq_headers: dict[str, str] = {
        k: v
        for k, v in msg.headers.items()
        if k.strip() and k.strip().lower() not in _RESERVED_DLQ_HEADERS
    }
    dlq_headers["x-dlq-source-topic"] = msg.topic
    dlq_headers["x-dlq-source-ack-token"] = msg.ack_token
    if msg.partition is not None:
        dlq_headers["x-dlq-source-partition"] = str(msg.partition)
    if msg.offset is not None:
        dlq_headers["x-dlq-source-offset"] = str(msg.offset)
    if "x-event-id" in msg.headers:
        dlq_headers["x-dlq-original-event-id"] = msg.headers["x-event-id"]
    if "x-produced-at-utc" in msg.headers:
        dlq_headers["x-dlq-original-produced-at-utc"] = msg.headers["x-produced-at-utc"]

    return PubSubEnvelope.create(
        event_type=event_type,
        payload_bytes=msg.payload_bytes,
        partition_key=msg.key,
        correlation_id=msg.headers.get("x-correlation-id"),
        schema_id=msg.headers.get("x-schema-id"),
        headers=dlq_headers,
        max_payload_bytes=max(DEFAULT_MAX_PUBSUB_PAYLOAD_BYTES, len(msg.payload_bytes)),
    )
