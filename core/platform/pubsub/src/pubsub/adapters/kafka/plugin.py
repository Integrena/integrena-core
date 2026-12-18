"""BrokerTransportPlugin registering the open ``kafka://`` wire-protocol scheme."""

from __future__ import annotations

from pubsub.adapters.kafka.consumer import KafkaBatchConsumer
from pubsub.adapters.kafka.publisher import KafkaMessagePublisher
from pubsub.domain import (
    BrokerScheme,
    KafkaConsumerConfig,
    KafkaProducerConfig,
    KafkaSaslMechanism,
    KafkaSecurityConfig,
)
from pubsub.ports import (
    BatchConsumerPort,
    BatchMessageHandler,
    MessagePublisherPort,
    OAuthTokenProviderPort,
    SchemaValidatorPort,
)


class KafkaBrokerPlugin:
    """BrokerTransportPlugin registering ``kafka://`` for AWS MSK, Azure Event Hubs, GCP Kafka, Redpanda, Strimzi."""

    def __init__(
        self,
        *,
        bootstrap_servers: str,
        security: KafkaSecurityConfig | None = None,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
        client_id: str | None = None,
    ) -> None:
        if not bootstrap_servers.strip():
            raise ValueError("bootstrap_servers must be non-empty")
        resolved_security = security or KafkaSecurityConfig()
        if (
            resolved_security.sasl_mechanism is KafkaSaslMechanism.OAUTHBEARER
            and oauth_token_provider is None
        ):
            raise ValueError("oauth_token_provider is required when sasl_mechanism=OAUTHBEARER")
        clean_client_id: str | None = None
        if client_id is not None:
            clean_client_id = client_id.strip()
            if not clean_client_id:
                raise ValueError("client_id cannot be blank whitespace")
        self._bootstrap_servers = bootstrap_servers.strip()
        self._security = resolved_security
        self._oauth_token_provider = oauth_token_provider
        self._client_id = clean_client_id

    @property
    def scheme(self) -> str:
        return BrokerScheme.KAFKA.value

    def build_publisher(
        self,
        *,
        schema_validator: SchemaValidatorPort | None = None,
    ) -> MessagePublisherPort:
        return KafkaMessagePublisher(
            KafkaProducerConfig(
                bootstrap_servers=self._bootstrap_servers,
                client_id=self._client_id or "pubsub-producer",
                security=self._security,
            ),
            schema_validator=schema_validator,
            oauth_token_provider=self._oauth_token_provider,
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
    ) -> BatchConsumerPort:
        return KafkaBatchConsumer(
            KafkaConsumerConfig(
                bootstrap_servers=self._bootstrap_servers,
                group_id=group_id,
                client_id=self._client_id or "pubsub-consumer",
                max_batch_size=max_batch_size,
                max_batch_wait_ms=max_batch_wait_ms,
                dlq_destination_uri=dlq_destination_uri,
                security=self._security,
            ),
            source_uri=source_uri,
            handler=handler,
            dlq_publisher=dlq_publisher,
            oauth_token_provider=self._oauth_token_provider,
        )
