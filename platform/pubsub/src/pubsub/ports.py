"""Hexagonal broker-agnostic Ports for Pub/Sub publishers, micro-batch consumers, and plugins."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from typing import Protocol

from canonical import DomainError, Result
from pubsub.domain import (
    BatchDisposition,
    OAuthBearerToken,
    PublishReceipt,
    PubSubEnvelope,
    ReceivedMessage,
)

BatchMessageHandler = Callable[[Sequence[ReceivedMessage]], Awaitable[BatchDisposition]]


class SchemaValidatorPort(Protocol):
    """Optional Schema Registry / JSON Schema validator executed before publish or consume."""

    def validate(
        self,
        *,
        topic: str,
        payload_bytes: bytes,
        schema_id: str | None = None,
    ) -> Result[None, DomainError]: ...


class OAuthTokenProviderPort(Protocol):
    """Async OAuth2/OIDC bearer token provider for Kafka OAUTHBEARER (MSK, Event Hubs, Confluent)."""

    async def token(self) -> OAuthBearerToken: ...


class MessagePublisherPort(Protocol):
    """Broker-agnostic outbound publisher supporting single and pipelined batch publishing."""

    async def start(self) -> None: ...

    async def publish(
        self,
        destination_uri: str,
        envelope: PubSubEnvelope,
    ) -> Result[PublishReceipt, DomainError]: ...

    async def publish_batch(
        self,
        destination_uri: str,
        envelopes: Sequence[PubSubEnvelope],
    ) -> Result[tuple[PublishReceipt, ...], DomainError]: ...

    async def flush(self) -> None: ...

    async def close(self) -> None: ...


class BatchConsumerPort(Protocol):
    """Broker-agnostic micro-batch consumer supporting manual offset commits, seek-on-NACK, and DLQ."""

    async def start(self) -> None: ...

    async def consume_once(self) -> Result[int, DomainError]: ...

    async def stop(self) -> None: ...

    async def health_check(self) -> bool: ...


class BrokerTransportPlugin(Protocol):
    """Open-Closed plugin interface for registering broker adapters in BrokerTransportRegistry.

    Built-in core plugins cover ``kafka://`` (AWS MSK, Azure Event Hubs, GCP Managed Kafka,
    Confluent, Redpanda, Strimzi) and ``memory://``. Optional external plugins (such as
    ``pubsub-aws`` for ``sqs://`` or ``pubsub-gcp`` for ``gcp-pubsub://``)
    implement this Protocol without pulling cloud SDKs into ``integrena-core``.
    """

    @property
    def scheme(self) -> str: ...

    def build_publisher(
        self,
        *,
        schema_validator: SchemaValidatorPort | None = None,
    ) -> MessagePublisherPort: ...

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
    ) -> BatchConsumerPort: ...
