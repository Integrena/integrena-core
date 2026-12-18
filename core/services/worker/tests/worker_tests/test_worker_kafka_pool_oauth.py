"""Unit tests for ConnectionBackedCommandMessagePublisher and Kafka OAuth2 token bridging."""

from __future__ import annotations

import ipaddress
import json
from collections.abc import Sequence

import pytest

from connections import ConnectionAuthType, ConnectionProtocol, ConnectionSpec, ConnectionStatus
from energy.entities.models import ConnectionCategory
from pubsub import (
    BatchConsumerPort,
    BatchMessageHandler,
    BrokerConnectionProfile,
    ConnectionBrokerPool,
    MessagePublisherPort,
    OAuthTokenProviderPort,
    PublishReceipt,
    PubSubEnvelope,
    SchemaValidatorPort,
)
from security import IpAddress, SsrfPolicy
from seedwork import DomainError, InternalError, Result, TransientError
from worker.dependencies import (
    ConnectionBackedCommandMessagePublisher,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_backed_publisher_routes_external_kafka_connection_via_pool() -> None:
    class _Resolver:
        async def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]:
            assert hostname == "hes-ext.utility.example"
            return (ipaddress.ip_address("93.184.216.34"),)

    class _ExtPub(MessagePublisherPort):
        def __init__(self) -> None:
            self.sent: list[tuple[str, PubSubEnvelope]] = []
            self.fatal_once = False
            self.closed = 0

        async def start(self) -> None:
            return None

        async def publish(
            self, destination_uri: str, envelope: PubSubEnvelope
        ) -> Result[PublishReceipt, DomainError]:
            if self.fatal_once:
                return Result.fail(
                    InternalError(code="KAFKA_PRODUCER_FATAL", message="fatal broker error")
                )
            self.sent.append((destination_uri, envelope))
            return Result.ok(
                PublishReceipt(
                    destination_uri=destination_uri,
                    topic="itron.hes.commands",
                    message_id="ext-msg-1",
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
            self.closed += 1

    class _Builder:
        def __init__(self) -> None:
            self.pubs: list[_ExtPub] = []

        @property
        def scheme(self) -> str:
            return "kafka"

        def build_publisher(
            self,
            profile: BrokerConnectionProfile,
            *,
            schema_validator: SchemaValidatorPort | None = None,
            oauth_token_provider: OAuthTokenProviderPort | None = None,
        ) -> Result[MessagePublisherPort, DomainError]:
            _ = (profile, schema_validator, oauth_token_provider)
            pub = _ExtPub()
            self.pubs.append(pub)
            return Result.ok(pub)

        def build_consumer(
            self,
            profile: BrokerConnectionProfile,
            *,
            source_uri: str,
            group_id: str,
            handler: BatchMessageHandler,
            dlq_publisher: MessagePublisherPort | None = None,
            dlq_destination_uri: str | None = None,
            max_batch_size: int = 1000,
            max_batch_wait_ms: int = 200,
            oauth_token_provider: OAuthTokenProviderPort | None = None,
        ) -> Result[BatchConsumerPort, DomainError]:
            _ = (
                profile,
                source_uri,
                group_id,
                handler,
                dlq_publisher,
                dlq_destination_uri,
                max_batch_size,
                max_batch_wait_ms,
                oauth_token_provider,
            )
            raise AssertionError("not used")

    class _SecretStore:
        def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
            assert secret_ref == "itron_kafka_sasl"
            return Result.ok('{"username":"svc","password":"pw","mechanism":"SCRAM-SHA-512"}')

    builder = _Builder()
    pool = ConnectionBrokerPool(
        builders=(builder,),
        ssrf_policy=SsrfPolicy(),
        host_resolver=_Resolver(),
    )
    default_pub = _ExtPub()
    publisher = ConnectionBackedCommandMessagePublisher(
        default_publisher=default_pub,
        broker_pool=pool,
        secret_provider=_SecretStore(),
        allow_plaintext_brokers=False,
    )
    ext_conn = ConnectionSpec.create(
        slug="itron-hes-ext",
        name="Itron HES Kafka",
        category=ConnectionCategory.HES.value,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="hes-ext.utility.example:9093",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="itron_kafka_sasl",
    ).unwrap()

    ok = await publisher.publish_json(
        topic="itron.hes.commands",
        key="MTR-1",
        payload_bytes=b'{"cmd":1}',
        connection=ext_conn,
    )
    assert ok.is_ok
    assert ok.unwrap() == "ext-msg-1"
    assert len(default_pub.sent) == 0
    assert len(builder.pubs) == 1
    assert len(builder.pubs[0].sent) == 1

    # Simulate KAFKA_PRODUCER_FATAL -> auto-invalidate & translate to retryable BROKER_PUBLISH_FAILED
    builder.pubs[0].fatal_once = True
    fatal_res = await publisher.publish_json(
        topic="itron.hes.commands",
        key="MTR-2",
        payload_bytes=b'{"cmd":2}',
        connection=ext_conn,
    )
    assert fatal_res.is_err
    assert isinstance(fatal_res.unwrap_err(), TransientError)
    assert fatal_res.unwrap_err().code == "BROKER_PUBLISH_FAILED"
    assert builder.pubs[0].closed == 1

    # Next publish recreates a fresh external producer cleanly
    recovered = await publisher.publish_json(
        topic="itron.hes.commands",
        key="MTR-2",
        payload_bytes=b'{"cmd":2}',
        connection=ext_conn,
    )
    assert recovered.is_ok
    assert len(builder.pubs) == 2
    await publisher.aclose()
    assert builder.pubs[1].closed == 1


@pytest.mark.asyncio
@pytest.mark.unit
async def test_connection_backed_publisher_rejects_inactive_or_non_kafka_connection() -> None:
    class _UnusedPub(MessagePublisherPort):
        async def start(self) -> None:
            return None

        async def publish(
            self, destination_uri: str, envelope: PubSubEnvelope
        ) -> Result[PublishReceipt, DomainError]:
            _ = (destination_uri, envelope)
            raise AssertionError("should not publish")

        async def publish_batch(
            self, destination_uri: str, envelopes: Sequence[PubSubEnvelope]
        ) -> Result[tuple[PublishReceipt, ...], DomainError]:
            _ = (destination_uri, envelopes)
            return Result.ok(())

        async def flush(self) -> None:
            return None

        async def close(self) -> None:
            return None

    publisher = ConnectionBackedCommandMessagePublisher(
        default_publisher=_UnusedPub(),
        broker_pool=ConnectionBrokerPool(),
    )
    inactive_conn = ConnectionSpec(
        id="ig_conn_disabled",
        slug="disabled-hes",
        name="Disabled HES",
        category=ConnectionCategory.HES.value,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="hes-ext.utility.example:9093",
        auth_type=ConnectionAuthType.SASL_SSL,
        status=ConnectionStatus.DISABLED,
        secret_ref="itron_kafka_sasl",
    )
    res_inactive = await publisher.publish_json(
        topic="itron.hes.commands",
        key="MTR-1",
        payload_bytes=b"{}",
        connection=inactive_conn,
    )
    assert res_inactive.is_err
    assert res_inactive.unwrap_err().code == "BROKER_CONNECTION_INACTIVE"

    rest_conn = ConnectionSpec.create(
        slug="rest-hes",
        name="REST HES",
        category=ConnectionCategory.HES.value,
        vendor="itron",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://hes.utility.example",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    res_wrong_proto = await publisher.publish_json(
        topic="itron.hes.commands",
        key="MTR-1",
        payload_bytes=b"{}",
        connection=rest_conn,
    )
    assert res_wrong_proto.is_err
    assert res_wrong_proto.unwrap_err().code == "UNSUPPORTED_BROKER_SCHEME"


@pytest.mark.asyncio
@pytest.mark.unit
async def test_connection_backed_publisher_requires_token_manager_for_oauthbearer() -> None:
    class _UnusedPub(MessagePublisherPort):
        async def start(self) -> None:
            return None

        async def publish(
            self, destination_uri: str, envelope: PubSubEnvelope
        ) -> Result[PublishReceipt, DomainError]:
            _ = (destination_uri, envelope)
            raise AssertionError("should not publish")

        async def publish_batch(
            self, destination_uri: str, envelopes: Sequence[PubSubEnvelope]
        ) -> Result[tuple[PublishReceipt, ...], DomainError]:
            _ = (destination_uri, envelopes)
            return Result.ok(())

        async def flush(self) -> None:
            return None

        async def close(self) -> None:
            return None

    class _OAuthSecretStore:
        def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
            _ = secret_ref
            return Result.ok(
                json.dumps(
                    {
                        "mechanism": "OAUTHBEARER",
                        "token_url": "https://idp.example.com/oauth/token",
                        "client_id": "cli-1",
                        "client_secret": "sec-1",
                    }
                )
            )

    publisher = ConnectionBackedCommandMessagePublisher(
        default_publisher=_UnusedPub(),
        broker_pool=ConnectionBrokerPool(),
        secret_provider=_OAuthSecretStore(),
        oauth2_token_manager=None,
    )
    oauth_conn = ConnectionSpec.create(
        slug="oauth-hes",
        name="OAuth HES",
        category=ConnectionCategory.HES.value,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="hes-ext.utility.example:9093",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="oauth_secret",
    ).unwrap()
    res = await publisher.publish_json(
        topic="itron.hes.commands",
        key="MTR-1",
        payload_bytes=b"{}",
        connection=oauth_conn,
    )
    assert res.is_err
    assert res.unwrap_err().code == "OAUTH2_TOKEN_MANAGER_UNAVAILABLE"
