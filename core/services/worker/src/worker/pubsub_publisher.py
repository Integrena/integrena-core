"""Connection-backed command message publisher routing per connection or default cell broker."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from pathlib import Path

import structlog

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSecretLookupPort,
    ConnectionSpec,
    ConnectionStatus,
    JsonMessagePublisherPort,
    resolve_broker_connection_auth,
)
from http_client import OAuth2TokenManagerPort
from pubsub import (
    BrokerAuthMode,
    BrokerConnectionProfile,
    BrokerScheme,
    ConnectionBrokerPool,
    KafkaSaslMechanism,
    MessagePublisherPort,
    OAuthTokenProviderPort,
    PubSubEnvelope,
)
from security import scrub_string_value
from seedwork import DomainError, Result, TransientError, ValidationError
from worker.pubsub_auth import _DistributedOAuth2KafkaTokenProvider

logger = structlog.get_logger(__name__)

_DEFAULT_COMMAND_EVENT_TYPE = "platform.command"
_RESERVED_PUBSUB_HEADERS: frozenset[str] = frozenset(
    {
        "x-event-id",
        "x-event-type",
        "x-produced-at-utc",
        "x-correlation-id",
        "x-schema-id",
    }
)
_BROKER_AUTH_MODE_MAP: Mapping[ConnectionAuthType, BrokerAuthMode] = {
    ConnectionAuthType.NONE: BrokerAuthMode.NONE,
    ConnectionAuthType.MTLS: BrokerAuthMode.MTLS,
    ConnectionAuthType.SASL_PLAINTEXT: BrokerAuthMode.SASL_PLAINTEXT,
    ConnectionAuthType.SASL_SSL: BrokerAuthMode.SASL_SSL,
}
_FATAL_PRODUCER_ERROR_CODES: frozenset[str] = frozenset({"KAFKA_PRODUCER_FATAL", "PRODUCER_CLOSED"})


class ConnectionBackedCommandMessagePublisher(JsonMessagePublisherPort):
    """Routes command publishes to per-connection external brokers or the internal cell bus."""

    def __init__(
        self,
        *,
        default_publisher: MessagePublisherPort,
        broker_pool: ConnectionBrokerPool,
        default_publisher_factory: Callable[[], MessagePublisherPort] | None = None,
        secret_provider: ConnectionSecretLookupPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_dir: Path | None = None,
        allow_plaintext_brokers: bool = False,
    ) -> None:
        self._default_publisher = default_publisher
        self._default_publisher_factory = default_publisher_factory
        self._broker_pool = broker_pool
        self._secret_provider = secret_provider
        self._oauth2_token_manager = oauth2_token_manager
        self._mtls_dir = mtls_dir
        self._allow_plaintext_brokers = allow_plaintext_brokers
        self._default_started = False
        self._closed = False
        self._start_lock = asyncio.Lock()

    async def _ensure_default_started(self) -> Result[MessagePublisherPort, DomainError]:
        async with self._start_lock:
            if self._closed:
                return Result.fail(
                    TransientError(
                        code="BROKER_POOL_CLOSED",
                        message="Command message publisher is closing or closed.",
                        remediation_hint="Retry publication on an active worker instance.",
                    )
                )
            if not self._default_started:
                try:
                    await self._default_publisher.start()
                except ValueError as exc:
                    safe_err = scrub_string_value(str(exc))
                    logger.exception("kafka_command_publisher_config_invalid", error=safe_err)
                    return Result.fail(
                        ValidationError(
                            code="INVALID_BROKER_CONFIG",
                            message=f"Invalid default Kafka command publisher config: {safe_err}",
                            remediation_hint=(
                                "Verify INTEGRENA_KAFKA_* bootstrap, TLS, and SASL configuration."
                            ),
                        )
                    )
                except (OSError, TimeoutError, RuntimeError) as exc:
                    safe_err = scrub_string_value(str(exc))
                    logger.exception("kafka_command_publisher_start_failed", error=safe_err)
                    return Result.fail(
                        TransientError(
                            code="BROKER_PUBLISHER_START_FAILED",
                            message=f"Failed to start default Kafka command publisher: {safe_err}",
                            remediation_hint=(
                                "Verify Kafka broker connectivity, TLS configuration, and credentials."
                            ),
                        )
                    )
                self._default_started = True
            return Result.ok(self._default_publisher)

    async def _reset_default_publisher(self, failed_publisher: MessagePublisherPort) -> None:
        to_close: MessagePublisherPort | None = None
        async with self._start_lock:
            if self._default_publisher is failed_publisher:
                to_close = self._default_publisher
                self._default_started = False
                if not self._closed and self._default_publisher_factory is not None:
                    self._default_publisher = self._default_publisher_factory()
        if to_close is not None:
            try:
                await to_close.close()
            except Exception as exc:  # Cleanup boundary must not mask retryable error
                logger.exception(
                    "default_broker_publisher_close_failed",
                    error=scrub_string_value(str(exc)),
                )

    async def _publish_external_connection(
        self,
        *,
        connection: ConnectionSpec,
        dest_uri: str,
        envelope: PubSubEnvelope,
    ) -> Result[str, DomainError]:
        if connection.status is not ConnectionStatus.ACTIVE:
            return Result.fail(
                ValidationError(
                    code="BROKER_CONNECTION_INACTIVE",
                    message=(
                        f"External broker connection '{connection.slug}' is not ACTIVE "
                        f"(status={connection.status.value})."
                    ),
                    remediation_hint="Re-activate the broker connection before publishing.",
                )
            )
        if connection.protocol is not ConnectionProtocol.KAFKA:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_BROKER_SCHEME",
                    message=(
                        f"Connection '{connection.slug}' uses protocol '{connection.protocol.value}', "
                        "which is not supported by the broker publisher."
                    ),
                    remediation_hint="Configure a KAFKA connection for broker command publishing.",
                )
            )
        auth_res = resolve_broker_connection_auth(
            connection_id=connection.id,
            auth_type=connection.auth_type,
            secret_ref=connection.secret_ref,
            secret_provider=self._secret_provider,
            public_config_json=connection.public_config_json,
            mtls_dir=self._mtls_dir,
            mtls_cert_path=connection.mtls_cert_path,
            allow_plaintext_brokers=self._allow_plaintext_brokers,
        )
        if auth_res.is_err:
            return Result.fail(auth_res.unwrap_err())
        resolved_auth = auth_res.unwrap()

        oauth_provider: OAuthTokenProviderPort | None = None
        if resolved_auth.sasl_mechanism == KafkaSaslMechanism.OAUTHBEARER.value:
            if self._oauth2_token_manager is None or resolved_auth.oauth2_config is None:
                return Result.fail(
                    TransientError(
                        code="OAUTH2_TOKEN_MANAGER_UNAVAILABLE",
                        message=(
                            f"External broker connection '{connection.slug}' requires OAUTHBEARER "
                            "but DistributedOAuth2TokenManager is not configured."
                        ),
                        remediation_hint=(
                            "Configure INTEGRENA_TOKEN_CIPHER_KEY so workers can mint OAuth2 tokens."
                        ),
                    )
                )
            oauth_provider = _DistributedOAuth2KafkaTokenProvider(
                self._oauth2_token_manager,
                resolved_auth.oauth2_config,
            )

        try:
            profile = BrokerConnectionProfile(
                connection_id=connection.id,
                scheme=BrokerScheme.KAFKA.value,
                endpoints=connection.endpoint_url,
                auth_mode=_BROKER_AUTH_MODE_MAP[resolved_auth.auth_type],
                sasl_mechanism=resolved_auth.sasl_mechanism,
                username=resolved_auth.username,
                password=resolved_auth.password,
                auth_fingerprint=resolved_auth.auth_fingerprint,
                ca_file=resolved_auth.ca_file,
                cert_file=resolved_auth.cert_file,
                key_file=resolved_auth.key_file,
            )
        except ValueError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=f"Invalid broker profile for '{connection.slug}': {exc}",
                    remediation_hint="Verify endpoint_url, auth_type, and secret_ref on the connection.",
                )
            )
        leased_pub: MessagePublisherPort | None = None
        async with self._broker_pool.acquire_publisher(
            profile,
            oauth_token_provider=oauth_provider,
        ) as pub_res:
            if pub_res.is_err:
                return Result.fail(pub_res.unwrap_err())
            leased_pub = pub_res.unwrap()
            send_res = await leased_pub.publish(dest_uri, envelope)

        if send_res.is_err:
            err = send_res.unwrap_err()
            if err.code in _FATAL_PRODUCER_ERROR_CODES:
                logger.error(
                    "external_broker_producer_invalidated_after_fatal_error",
                    connection_id=connection.id,
                    connection_slug=connection.slug,
                    error_code=err.code,
                )
                await self._broker_pool.invalidate(
                    connection.id,
                    expected_publisher=leased_pub,
                )
                return Result.fail(
                    TransientError(
                        code="BROKER_PUBLISH_FAILED",
                        message=(
                            f"External broker producer for '{connection.slug}' entered a fatal "
                            f"state ({err.code}) and was invalidated for retry."
                        ),
                        remediation_hint="DeliveryExecutor will recreate the producer on retry.",
                    )
                )
            return Result.fail(err)
        return Result.ok(send_res.unwrap().message_id)

    async def publish_json(
        self,
        *,
        topic: str,
        key: str,
        payload_bytes: bytes,
        correlation_id: str | None = None,
        headers: Mapping[str, str] | None = None,
        event_type: str = _DEFAULT_COMMAND_EVENT_TYPE,
        connection: ConnectionSpec | None = None,
    ) -> Result[str, DomainError]:
        filtered_headers: dict[str, str] = {}
        if headers:
            for k, v in headers.items():
                if k.strip().lower() not in _RESERVED_PUBSUB_HEADERS:
                    filtered_headers[k] = v
        env_res = PubSubEnvelope.create(
            event_type=event_type.strip() or _DEFAULT_COMMAND_EVENT_TYPE,
            payload_bytes=payload_bytes,
            partition_key=key,
            correlation_id=correlation_id,
            headers=filtered_headers or None,
        )
        if env_res.is_err:
            return Result.fail(env_res.unwrap_err())
        dest_uri = topic if "://" in topic else f"{BrokerScheme.KAFKA.value}://{topic}"
        envelope = env_res.unwrap()

        if connection is not None:
            return await self._publish_external_connection(
                connection=connection,
                dest_uri=dest_uri,
                envelope=envelope,
            )

        start_res = await self._ensure_default_started()
        if start_res.is_err:
            return Result.fail(start_res.unwrap_err())
        active_default = start_res.unwrap()
        pub_res = await active_default.publish(dest_uri, envelope)
        if pub_res.is_err:
            err = pub_res.unwrap_err()
            if err.code in _FATAL_PRODUCER_ERROR_CODES:
                logger.error(
                    "default_broker_producer_reset_after_fatal_error",
                    error_code=err.code,
                )
                await self._reset_default_publisher(active_default)
                return Result.fail(
                    TransientError(
                        code="BROKER_PUBLISH_FAILED",
                        message=(
                            f"Default cell broker producer entered a fatal state ({err.code}) "
                            "and was reset for retry."
                        ),
                        remediation_hint="DeliveryExecutor will recreate the producer on retry.",
                    )
                )
            return Result.fail(err)
        return Result.ok(pub_res.unwrap().message_id)

    async def aclose(self) -> None:
        try:
            await self._broker_pool.aclose()
        finally:
            to_close: MessagePublisherPort | None = None
            async with self._start_lock:
                self._closed = True
                if self._default_started:
                    self._default_started = False
                    to_close = self._default_publisher
            if to_close is not None:
                try:
                    await to_close.close()
                except Exception as exc:  # Shutdown cleanup must not mask prior errors
                    logger.exception(
                        "default_broker_publisher_close_failed",
                        error=scrub_string_value(str(exc)),
                    )


__all__ = ["ConnectionBackedCommandMessagePublisher"]
