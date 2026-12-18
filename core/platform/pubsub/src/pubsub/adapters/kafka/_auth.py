"""Typed librdkafka (confluent-kafka) protocols, TLS/SASL/OAuth config builder, and message parser."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Protocol, TypedDict

import confluent_kafka
import structlog
from confluent_kafka import Consumer, KafkaError, Message, Producer, TopicPartition

from pubsub.domain import (
    KafkaSaslMechanism,
    KafkaSecurityConfig,
    KafkaSecurityProtocol,
    ReceivedMessage,
)
from pubsub.ports import OAuthTokenProviderPort
from security import scrub_string_value
from seedwork import DomainError, Result, UpstreamFailureError

logger = structlog.get_logger(__name__)

LibrdkafkaConfigValue = (
    str
    | int
    | float
    | bool
    | Callable[[str | None], tuple[str, float]]
    | Callable[[KafkaError], None]
)


class _SubscribeKwargs(TypedDict, total=False):
    on_assign: Callable[[Consumer, list[TopicPartition]], None]
    on_revoke: Callable[[Consumer, list[TopicPartition]], None]
    on_lost: Callable[[Consumer, list[TopicPartition]], None]


_OAUTH_REFRESH_SKEW_SECONDS = 30.0
_OAUTH_FETCH_TIMEOUT_SECONDS = 15.0


class LibrdkafkaMessageProtocol(Protocol):
    """Structural protocol satisfied by confluent_kafka.Message and unit test fakes."""

    def topic(self) -> str | None: ...
    def partition(self) -> int | None: ...
    def offset(self) -> int | None: ...
    def key(self) -> bytes | None: ...
    def value(self) -> bytes | None: ...
    def headers(
        self,
    ) -> Mapping[str, bytes | str | None] | Sequence[tuple[str, bytes | str | None]] | None: ...
    def error(self) -> KafkaError | None: ...
    def timestamp(self) -> tuple[int, int]: ...


DeliveryCallbackFn = Callable[[KafkaError | None, LibrdkafkaMessageProtocol], None]
PartitionRebalanceHook = Callable[[Sequence[TopicPartition]], None]


class LibrdkafkaProducerProtocol(Protocol):
    """Structural protocol for librdkafka Producer operations."""

    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        headers: list[tuple[str, bytes | str | None]] | None = None,
        on_delivery: DeliveryCallbackFn | None = None,
    ) -> None: ...
    def poll(self, timeout: float = -1) -> int: ...
    def flush(self, timeout: float = -1) -> int: ...


class TopicPartitionResultProtocol(Protocol):
    """Structural protocol for committed TopicPartition results returned by librdkafka."""

    @property
    def topic(self) -> str: ...
    @property
    def partition(self) -> int: ...
    @property
    def offset(self) -> int: ...
    @property
    def error(self) -> KafkaError | None: ...


class LibrdkafkaConsumerProtocol(Protocol):
    """Structural protocol for librdkafka Consumer operations."""

    def subscribe(
        self,
        topics: list[str],
        *,
        on_assign: PartitionRebalanceHook | None = None,
        on_revoke: PartitionRebalanceHook | None = None,
        on_lost: PartitionRebalanceHook | None = None,
    ) -> None: ...
    def consume(
        self, num_messages: int = 1, timeout: float = -1
    ) -> Sequence[LibrdkafkaMessageProtocol]: ...
    def commit(
        self, *, offsets: list[TopicPartition], asynchronous: bool = True
    ) -> Sequence[TopicPartitionResultProtocol] | None: ...
    def seek(self, partition: TopicPartition) -> None: ...
    def close(self) -> None: ...


class ConfluentProducerAdapter(LibrdkafkaProducerProtocol):
    """Thin typed wrapper adapting confluent_kafka.Producer with scrubbed error_cb."""

    def __init__(
        self,
        config: dict[str, LibrdkafkaConfigValue],
        *,
        on_fatal_error: Callable[[str], None] | None = None,
    ) -> None:
        final_cfg = dict(config)

        def _error_cb(err: KafkaError) -> None:
            safe_msg = scrub_string_value(str(err))
            logger.error(
                "librdkafka_producer_error",
                code=err.code(),
                fatal=err.fatal(),
                error=safe_msg,
            )
            if err.fatal() and on_fatal_error is not None:
                on_fatal_error(safe_msg)

        final_cfg["error_cb"] = _error_cb
        self._inner = Producer(final_cfg)

    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        headers: list[tuple[str, bytes | str | None]] | None = None,
        on_delivery: DeliveryCallbackFn | None = None,
    ) -> None:
        if on_delivery is None:
            self._inner.produce(topic, value=value, key=key, headers=headers)
            return

        def _bridge(err: KafkaError | None, msg: Message) -> None:
            on_delivery(err, msg)

        self._inner.produce(topic, value=value, key=key, headers=headers, on_delivery=_bridge)

    def poll(self, timeout: float = -1) -> int:
        return self._inner.poll(timeout)

    def flush(self, timeout: float = -1) -> int:
        return self._inner.flush(timeout)


class ConfluentConsumerAdapter(LibrdkafkaConsumerProtocol):
    """Thin typed wrapper adapting confluent_kafka.Consumer with rebalance hooks & error_cb."""

    def __init__(
        self,
        config: dict[str, LibrdkafkaConfigValue],
        *,
        on_fatal_error: Callable[[str], None] | None = None,
    ) -> None:
        final_cfg = dict(config)

        def _error_cb(err: KafkaError) -> None:
            safe_msg = scrub_string_value(str(err))
            logger.error(
                "librdkafka_consumer_error",
                code=err.code(),
                fatal=err.fatal(),
                error=safe_msg,
            )
            if err.fatal() and on_fatal_error is not None:
                on_fatal_error(safe_msg)

        final_cfg["error_cb"] = _error_cb
        self._inner = Consumer(final_cfg)

    def subscribe(
        self,
        topics: list[str],
        *,
        on_assign: PartitionRebalanceHook | None = None,
        on_revoke: PartitionRebalanceHook | None = None,
        on_lost: PartitionRebalanceHook | None = None,
    ) -> None:
        def _wrap(
            hook: PartitionRebalanceHook,
        ) -> Callable[[Consumer, list[TopicPartition]], None]:
            def _cb(_consumer: Consumer, partitions: list[TopicPartition]) -> None:
                hook(partitions)

            return _cb

        # confluent_kafka C extension rejects explicitly passed None kwargs with TypeError.
        kwargs: _SubscribeKwargs = {}
        if on_assign is not None:
            kwargs["on_assign"] = _wrap(on_assign)
        if on_revoke is not None:
            kwargs["on_revoke"] = _wrap(on_revoke)
        if on_lost is not None:
            kwargs["on_lost"] = _wrap(on_lost)
        self._inner.subscribe(topics, **kwargs)

    def consume(
        self, num_messages: int = 1, timeout: float = -1
    ) -> Sequence[LibrdkafkaMessageProtocol]:
        return self._inner.consume(num_messages=num_messages, timeout=timeout)

    def commit(
        self, *, offsets: list[TopicPartition], asynchronous: bool = True
    ) -> list[TopicPartition] | None:
        if asynchronous:
            self._inner.commit(offsets=offsets, asynchronous=True)
            return None
        return self._inner.commit(offsets=offsets, asynchronous=False)

    def seek(self, partition: TopicPartition) -> None:
        self._inner.seek(partition)

    def close(self) -> None:
        self._inner.close()


def _build_sync_oauth_cb(
    provider: OAuthTokenProviderPort,
    *,
    event_loop: asyncio.AbstractEventLoop | None = None,
) -> Callable[[str | None], tuple[str, float]]:
    """Bridge async OAuthTokenProviderPort safely onto librdkafka's synchronous oauth_cb hook."""

    def _oauth_cb(_oauth_config: str | None) -> tuple[str, float]:
        try:
            if event_loop is not None:
                if not event_loop.is_running():
                    raise RuntimeError(
                        "Target event loop for OAUTHBEARER token callback is closed or not running"
                    )
                try:
                    running_here = asyncio.get_running_loop()
                except RuntimeError:
                    running_here = None
                if running_here is event_loop:
                    raise RuntimeError(
                        "OAUTHBEARER callback cannot execute synchronously on the active event loop thread"
                    )
                coro = provider.token()
                try:
                    fut = asyncio.run_coroutine_threadsafe(coro, event_loop)
                except BaseException:
                    coro.close()
                    raise
                try:
                    tok = fut.result(timeout=_OAUTH_FETCH_TIMEOUT_SECONDS)
                except TimeoutError:
                    fut.cancel()
                    raise
            else:
                tok = asyncio.run(provider.token())
        except Exception as exc:  # noqa: BLE001  # Scrub credentials before surfacing to C librdkafka logs
            safe_err = scrub_string_value(str(exc))
            logger.error("kafka_oauth_token_fetch_failed", error=safe_err)
            raise RuntimeError(f"OAUTHBEARER token fetch failed: {safe_err}") from None

        now = time.time()
        remaining = tok.expires_at_epoch - now
        if remaining <= 0.0:
            logger.error("kafka_oauth_token_already_expired")
            raise RuntimeError("OAUTHBEARER provider returned an already-expired token")
        effective_expiry = min(
            tok.expires_at_epoch,
            max(now + remaining * 0.8, tok.expires_at_epoch - _OAUTH_REFRESH_SKEW_SECONDS),
        )
        return (tok.access_token, effective_expiry)

    return _oauth_cb


def build_librdkafka_security_config(
    security: KafkaSecurityConfig,
    *,
    oauth_token_provider: OAuthTokenProviderPort | None = None,
    event_loop: asyncio.AbstractEventLoop | None = None,
) -> dict[str, LibrdkafkaConfigValue]:
    """Build librdkafka TLS/mTLS + SASL config dict without any cloud-vendor SDK dependency."""
    cfg: dict[str, LibrdkafkaConfigValue] = {
        "security.protocol": security.protocol.value,
    }
    uses_tls = security.protocol in (
        KafkaSecurityProtocol.SSL,
        KafkaSecurityProtocol.SASL_SSL,
    )
    if uses_tls:
        cfg["enable.ssl.certificate.verification"] = True
        cfg["ssl.endpoint.identification.algorithm"] = (
            "https" if security.check_hostname else "none"
        )
        if security.ca_file:
            cfg["ssl.ca.location"] = security.ca_file
        if security.cert_file and security.key_file:
            cfg["ssl.certificate.location"] = security.cert_file
            cfg["ssl.key.location"] = security.key_file
        if security.key_password:
            cfg["ssl.key.password"] = security.key_password

    if security.sasl_mechanism is not None:
        cfg["sasl.mechanisms"] = security.sasl_mechanism.value
        if security.sasl_mechanism is KafkaSaslMechanism.OAUTHBEARER:
            if oauth_token_provider is None:
                raise ValueError("oauth_token_provider is required when sasl_mechanism=OAUTHBEARER")
            cfg["oauth_cb"] = _build_sync_oauth_cb(oauth_token_provider, event_loop=event_loop)
        else:
            if security.sasl_username is not None:
                cfg["sasl.username"] = security.sasl_username
            if security.sasl_password is not None:
                cfg["sasl.password"] = security.sasl_password
    return cfg


@dataclass(frozen=True)
class FetchedPartitionRecord:
    """Strictly-typed Kafka partition/offset coordinate paired with a broker-agnostic ReceivedMessage."""

    topic: str
    partition: int
    offset: int
    message: ReceivedMessage


def parse_librdkafka_record(
    msg: LibrdkafkaMessageProtocol,
) -> Result[FetchedPartitionRecord, DomainError]:
    """Translate a librdkafka Message into non-optional partition/offset coordinates + ReceivedMessage."""
    raw_topic = msg.topic()
    raw_part = msg.partition()
    raw_off = msg.offset()
    if not raw_topic or not raw_topic.strip():
        return Result.fail(
            UpstreamFailureError(
                code="INVALID_KAFKA_MESSAGE_METADATA",
                message="librdkafka message is missing a valid topic name.",
                remediation_hint="Inspect broker protocol version and librdkafka client health.",
            )
        )
    if raw_part is None or raw_part < 0 or raw_off is None or raw_off < 0:
        return Result.fail(
            UpstreamFailureError(
                code="INVALID_KAFKA_MESSAGE_METADATA",
                message=(
                    f"librdkafka message on '{raw_topic}' has invalid coordinates "
                    f"(partition={raw_part}, offset={raw_off})."
                ),
                remediation_hint="Verify consumer partition assignment and broker log integrity.",
            )
        )

    headers: dict[str, str] = {}
    raw_headers = msg.headers()
    if raw_headers:
        items = raw_headers.items() if isinstance(raw_headers, Mapping) else raw_headers
        for k, v in items:
            if isinstance(v, bytes):
                headers[str(k)] = v.decode("utf-8", errors="replace")
            elif isinstance(v, str):
                headers[str(k)] = v
            else:
                headers[str(k)] = ""
    raw_key = msg.key()
    key_str = raw_key.decode("utf-8", errors="replace") if isinstance(raw_key, bytes) else None
    ts_type, ts_ms = msg.timestamp()
    if ts_type != confluent_kafka.TIMESTAMP_NOT_AVAILABLE and ts_ms >= 0:
        try:
            ts_utc = datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC)
        except (OverflowError, OSError, ValueError):
            ts_utc = datetime.now(UTC)
    else:
        ts_utc = datetime.now(UTC)

    raw_val = msg.value()
    ack_token = f"{raw_part}:{raw_off}"
    received = ReceivedMessage(
        topic=raw_topic,
        ack_token=ack_token,
        key=key_str,
        payload_bytes=raw_val if raw_val is not None else b"",
        headers=MappingProxyType(headers),
        timestamp_utc=ts_utc,
        message_id=f"{raw_topic}:{raw_part}:{raw_off}",
        partition=raw_part,
        offset=raw_off,
    )
    return Result.ok(
        FetchedPartitionRecord(
            topic=raw_topic,
            partition=raw_part,
            offset=raw_off,
            message=received,
        )
    )


def parse_librdkafka_message(
    msg: LibrdkafkaMessageProtocol,
) -> Result[ReceivedMessage, DomainError]:
    """Translate a librdkafka Message into an immutable ReceivedMessage without sentinel coercion."""
    rec_res = parse_librdkafka_record(msg)
    if rec_res.is_err:
        return Result.fail(rec_res.unwrap_err())
    return Result.ok(rec_res.unwrap().message)
