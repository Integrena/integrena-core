"""Composition root DI assembly for worker adapters, connector registries, activities, and handlers."""

from __future__ import annotations

import asyncio
import math
import os
import secrets
import socket
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType

import httpx
import structlog
from temporalio.client import Client

from audit import DatabaseProviderRawEventRepository
from config import RuntimeEnvironment, RuntimeSettings
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSecretLookupPort,
    ConnectionSpec,
    ConnectionStatus,
    DatabaseProviderConnectionRepository,
    DatabaseProviderOAuth2TokenRepository,
    DatabaseProviderSyncRunRepository,
    JsonMessagePublisherPort,
    resolve_broker_connection_auth,
)
from database import DatabaseProvider
from delivery_ledger import (
    DatabaseProviderDeliveryLedgerRepository,
    TwoPhaseDeliveryExecutor,
)
from entity_map import DatabaseProviderGlobalEntityMapRepository
from http_client import (
    DistributedOAuth2Config,
    DistributedOAuth2TokenManager,
    OAuth2TokenManagerPort,
    ResilientHttpClient,
    SoapMtlsClient,
    resolve_mtls_config_from_dir,
)
from notification import (
    CompileNotificationUseCase,
    DeliverNotificationChannelUseCase,
    Jinja2TemplateRenderer,
    NotificationActivities,
    NotificationRetentionService,
    SqlAlchemyNotificationUnitOfWork,
    build_default_channel_strategies,
)
from plugins.worker import (
    WorkerPlatformContext,
    WorkerPluginBundle,
    WorkerSolutionPlugin,
    load_worker_plugins,
)
from pubsub import (
    BrokerAuthMode,
    BrokerConnectionProfile,
    BrokerScheme,
    ConnectionBrokerPool,
    KafkaBrokerPlugin,
    KafkaSaslMechanism,
    KafkaSecurityConfig,
    KafkaSecurityProtocol,
    MessagePublisherPort,
    OAuthBearerToken,
    OAuthTokenProviderPort,
    PubSubEnvelope,
)
from secret_store import MountedSecretsProvider
from security import SsrfPolicy, resolve_token_cipher, scrub_string_value
from security.http_ssrf import build_ssrf_pinned_http_client
from seedwork import DomainError, Result, TransientError, ValidationError
from storage.adapters import ObstoreObjectStorage
from storage.claim_check import ClaimCheckRouter
from temporal import (
    StreamCorrelationResolverPort,
    TemporalConnectionConfig,
    TemporalTlsConfig,
    WorkflowCatalog,
    egress_task_queue,
)
from worker.catalog import build_cell_passthrough_modules, build_cell_workflow_catalog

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


def build_kafka_security_config(
    settings: RuntimeSettings,
    *,
    environ: Mapping[str, str] | None = None,
) -> KafkaSecurityConfig:
    """Build validated Kafka TLS/mTLS + SASL config from environment variables."""
    env_map = os.environ if environ is None else environ
    default_proto = (
        KafkaSecurityProtocol.PLAINTEXT.value
        if settings.env is RuntimeEnvironment.LOCAL
        else KafkaSecurityProtocol.SSL.value
    )
    raw_proto = env_map.get("INTEGRENA_KAFKA_SECURITY_PROTOCOL", default_proto).strip().upper()
    protocol = KafkaSecurityProtocol(raw_proto or default_proto)
    raw_mech = env_map.get("INTEGRENA_KAFKA_SASL_MECHANISM", "").strip()
    sasl_mechanism = KafkaSaslMechanism(raw_mech.upper()) if raw_mech else None
    return KafkaSecurityConfig(
        protocol=protocol,
        sasl_mechanism=sasl_mechanism,
        sasl_username=env_map.get("INTEGRENA_KAFKA_SASL_USERNAME", "").strip() or None,
        sasl_password=env_map.get("INTEGRENA_KAFKA_SASL_PASSWORD", "").strip() or None,
        ca_file=env_map.get("INTEGRENA_KAFKA_CA_FILE", "").strip() or None,
        cert_file=env_map.get("INTEGRENA_KAFKA_CERT_FILE", "").strip() or None,
        key_file=env_map.get("INTEGRENA_KAFKA_KEY_FILE", "").strip() or None,
    )


def _unique_client_id(prefix: str) -> str:
    host = socket.gethostname().strip()[:32] or "worker"
    return f"{prefix}-{host}-{os.getpid()}-{secrets.token_hex(3)}"


_BROKER_AUTH_MODE_MAP: Mapping[ConnectionAuthType, BrokerAuthMode] = {
    ConnectionAuthType.NONE: BrokerAuthMode.NONE,
    ConnectionAuthType.MTLS: BrokerAuthMode.MTLS,
    ConnectionAuthType.SASL_PLAINTEXT: BrokerAuthMode.SASL_PLAINTEXT,
    ConnectionAuthType.SASL_SSL: BrokerAuthMode.SASL_SSL,
}
_FATAL_PRODUCER_ERROR_CODES: frozenset[str] = frozenset({"KAFKA_PRODUCER_FATAL", "PRODUCER_CLOSED"})


class _DistributedOAuth2KafkaTokenProvider(OAuthTokenProviderPort):
    """Bridges platform OAuth2TokenManagerPort onto Kafka OAUTHBEARER token callbacks."""

    def __init__(
        self,
        token_manager: OAuth2TokenManagerPort,
        oauth2_config: DistributedOAuth2Config,
    ) -> None:
        self._token_manager = token_manager
        self._oauth2_config = oauth2_config
        self._last_access_token: str | None = None
        self._last_expires_at: float = 0.0

    async def token(self) -> OAuthBearerToken:
        now = time.time()
        # If librdkafka re-invokes oauth_cb while the previous token is still well inside its
        # validity window (either broker revocation or librdkafka's 80% proactive refresh window),
        # perform a CAS-guarded refresh_if_unchanged so pods never loop on a revoked token or
        # cause an IdP thundering herd.
        if (
            self._last_access_token is not None
            and now < self._last_expires_at - self._oauth2_config.proactive_buffer_seconds
        ):
            res = await self._token_manager.refresh_if_unchanged(
                self._oauth2_config,
                stale_access_token=self._last_access_token,
            )
        else:
            res = await self._token_manager.get_valid_token(self._oauth2_config)
        if res.is_err:
            err = res.unwrap_err()
            raise RuntimeError(f"OAuth2 token exchange failed ({err.code}): {err.message}")
        tok = res.unwrap()
        expires_epoch = tok.expires_at_utc.timestamp()
        self._last_access_token = tok.access_token
        self._last_expires_at = expires_epoch
        return OAuthBearerToken(
            access_token=tok.access_token,
            expires_at_epoch=expires_epoch,
        )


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
                    logger.exception(
                        "kafka_command_publisher_config_invalid",
                        error=safe_err,
                    )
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
                    logger.exception(
                        "kafka_command_publisher_start_failed",
                        error=safe_err,
                    )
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


def _resolve_mtls_dir(
    settings: RuntimeSettings,
    environ: Mapping[str, str] | None,
) -> Path | None:
    if environ is not None:
        raw = environ.get("INTEGRENA_MTLS_DIR", "").strip()
        return Path(raw) if raw else None
    return settings.mtls_dir


def build_temporal_connection_config(
    settings: RuntimeSettings,
    *,
    identity: str | None = None,
    environ: Mapping[str, str] | None = None,
) -> TemporalConnectionConfig:
    """Build a centralized platform/temporal connection config with optional TLS/mTLS."""
    env_map = os.environ if environ is None else environ
    ca_cert = env_map.get("INTEGRENA_TEMPORAL_TLS_CA_CERT", "").strip() or None
    client_cert = env_map.get("INTEGRENA_TEMPORAL_TLS_CLIENT_CERT", "").strip() or None
    client_key = env_map.get("INTEGRENA_TEMPORAL_TLS_CLIENT_KEY", "").strip() or None
    domain = env_map.get("INTEGRENA_TEMPORAL_TLS_DOMAIN", "").strip() or None
    tls_cfg = (
        TemporalTlsConfig(
            ca_cert_path=ca_cert,
            client_cert_path=client_cert,
            client_key_path=client_key,
            domain=domain,
        )
        if any((ca_cert, client_cert, client_key, domain))
        else None
    )
    return TemporalConnectionConfig(
        target_host=settings.temporal_address,
        namespace=settings.temporal_namespace,
        tls=tls_cfg,
        identity=identity,
    )


def validate_worker_startup_config(
    settings: RuntimeSettings,
    *,
    environ: Mapping[str, str] | None = None,
    plugins: Sequence[WorkerSolutionPlugin] | None = None,
) -> None:
    """Validate mTLS bundle, Temporal TLS, Kafka security, RuntimeSettings, and enabled plugins."""
    resolve_mtls_config_from_dir(_resolve_mtls_dir(settings, environ))
    build_temporal_connection_config(settings, environ=environ)
    build_kafka_security_config(settings, environ=environ)
    if not settings.object_store_bucket.strip():
        raise ValueError("RuntimeSettings.object_store_bucket must be non-empty.")
    resolved_plugins = (
        tuple(plugins) if plugins is not None else load_worker_plugins(settings.enabled_solutions)
    )
    for plugin in resolved_plugins:
        plugin.validate_startup_config(settings, environ=environ)


@dataclass
class WorkerDependencies:
    """Lifecycle-managed Layer-1 worker dependencies + composed solution plugin bundles."""

    settings: RuntimeSettings
    db_provider: DatabaseProvider
    object_storage: ObstoreObjectStorage
    http_client: ResilientHttpClient
    soap_client: SoapMtlsClient
    claim_check_router: ClaimCheckRouter
    gem_repo: DatabaseProviderGlobalEntityMapRepository
    delivery_ledger_repo: DatabaseProviderDeliveryLedgerRepository
    connection_repo: DatabaseProviderConnectionRepository
    secret_provider: MountedSecretsProvider | None
    sync_run_repo: DatabaseProviderSyncRunRepository
    raw_event_repo: DatabaseProviderRawEventRepository
    oauth2_token_store: DatabaseProviderOAuth2TokenRepository | None
    oauth2_token_manager: DistributedOAuth2TokenManager | None
    delivery_executor: TwoPhaseDeliveryExecutor
    broker_pool: ConnectionBrokerPool
    command_message_publisher: ConnectionBackedCommandMessagePublisher
    notification_http_client: httpx.AsyncClient
    notification_activities: NotificationActivities
    notification_retention_service: NotificationRetentionService
    plugins: tuple[WorkerSolutionPlugin, ...]
    plugin_bundles: tuple[WorkerPluginBundle, ...]
    workflow_catalog: WorkflowCatalog
    passthrough_modules: tuple[str, ...]
    egress_rate_limits: Mapping[str, float]
    static_egress_slugs: tuple[str, ...] = field(default=())
    mtls_configured: bool = False

    async def discover_egress_slugs(self) -> tuple[str, ...]:
        """Collect validated outbound egress queue slugs across all enabled solution plugins."""
        slugs: set[str] = set(self.static_egress_slugs)
        for bundle in self.plugin_bundles:
            for slug in await bundle.discover_egress_slugs(self.connection_repo):
                clean = slug.strip().lower()
                if not clean:
                    continue
                try:
                    egress_task_queue(clean)
                except ValueError as exc:
                    logger.exception(
                        "worker_discovered_egress_slug_invalid_skipped",
                        plugin=bundle.plugin_name,
                        slug=slug,
                        error=scrub_string_value(str(exc)),
                    )
                    continue
                slugs.add(clean)
        return tuple(sorted(slugs))

    def build_stream_correlation_resolvers(self) -> Mapping[str, StreamCorrelationResolverPort]:
        """Merge IoC correlation resolvers across all enabled solution plugins (fail-closed)."""
        merged: dict[str, StreamCorrelationResolverPort] = {}
        for bundle in self.plugin_bundles:
            for trigger_name, resolver in bundle.stream_correlation_resolvers.items():
                clean_trigger = trigger_name.strip().lower()
                if not clean_trigger:
                    raise ValueError(
                        f"Plugin '{bundle.plugin_name}' registered an empty stream correlation trigger."
                    )
                if clean_trigger in merged:
                    raise ValueError(
                        f"Duplicate stream correlation resolver for trigger '{clean_trigger}'."
                    )
                merged[clean_trigger] = resolver
        return MappingProxyType(merged)

    def all_activity_handlers(self) -> tuple[object, ...]:
        """Return all platform + plugin activity handlers for declarative tier collection."""
        handlers: list[object] = [self.notification_activities]
        for bundle in self.plugin_bundles:
            handlers.extend(bundle.activity_handlers)
        return tuple(handlers)

    def build_critical_activity_handlers(self, *, temporal_client: Client) -> tuple[object, ...]:
        """Assemble critical-lane activity handlers backed by the shared DI container."""
        handlers: list[object] = list(self.all_activity_handlers())
        for bundle in self.plugin_bundles:
            if bundle.build_critical_handlers is not None:
                handlers.extend(bundle.build_critical_handlers(temporal_client))
        return tuple(handlers)

    async def aclose(self) -> None:
        """Close all plugin bundles and pooled HTTP, Kafka, OAuth2, and PostgreSQL resources."""
        closers: list[tuple[str, Callable[[], Awaitable[None]]]] = [
            (f"plugin:{bundle.plugin_name}", bundle.aclose)
            for bundle in reversed(self.plugin_bundles)
        ]
        closers.append(("command_message_publisher", self.command_message_publisher.aclose))
        if self.oauth2_token_manager is not None:
            closers.append(("oauth2_token_manager", self.oauth2_token_manager.aclose))
        closers.extend(
            (
                ("notification_http_client", self.notification_http_client.aclose),
                ("http_client", self.http_client.aclose),
                ("db_provider", self.db_provider.close),
            )
        )
        await _close_resources_safely(closers)


async def _close_resources_safely(
    closers: Sequence[tuple[str, Callable[[], Awaitable[None]]]],
) -> None:
    """Close every resource independently so one failure or interruption never leaks the rest."""
    pending_base_exc: BaseException | None = None
    for resource_name, close_fn in closers:
        try:
            await close_fn()
        except Exception as exc:  # Shutdown cleanup must close every remaining resource
            logger.exception(
                "worker_resource_close_failed",
                resource=resource_name,
                error=scrub_string_value(str(exc)),
            )
        # Shutdown teardown must finish closing remaining pools before re-raising BaseException.
        except BaseException as exc:
            if pending_base_exc is None:
                pending_base_exc = exc
            logger.exception(
                "worker_resource_close_interrupted",
                resource=resource_name,
                error=scrub_string_value(str(exc)),
            )
    if pending_base_exc is not None:
        raise pending_base_exc


async def build_worker_dependencies(
    settings: RuntimeSettings,
    *,
    environ: Mapping[str, str] | None = None,
    plugins: Sequence[WorkerSolutionPlugin] | None = None,
) -> WorkerDependencies:
    """Assemble production Layer-1 worker adapters and enabled WorkerSolutionPlugin bundles."""
    is_local = settings.env is RuntimeEnvironment.LOCAL

    mtls_dir = _resolve_mtls_dir(settings, environ)
    mtls_config = resolve_mtls_config_from_dir(mtls_dir)
    resolved_plugins = (
        tuple(plugins) if plugins is not None else load_worker_plugins(settings.enabled_solutions)
    )
    for plugin in resolved_plugins:
        plugin.validate_startup_config(settings, environ=environ)

    workflow_catalog = build_cell_workflow_catalog(resolved_plugins)
    passthrough_modules = build_cell_passthrough_modules(resolved_plugins)

    db_provider = DatabaseProvider.from_url(
        settings.database_url,
        statement_cache_size=settings.db_statement_cache_size,
    )
    http_client: ResilientHttpClient | None = None
    oauth2_token_manager: DistributedOAuth2TokenManager | None = None
    command_message_publisher: ConnectionBackedCommandMessagePublisher | None = None
    notification_http_client: httpx.AsyncClient | None = None
    plugin_bundles: list[WorkerPluginBundle] = []
    current_bundle: WorkerPluginBundle | None = None
    try:
        object_storage = ObstoreObjectStorage.from_cell_config(
            scheme=settings.object_store_scheme.value,
            endpoint=settings.object_store_endpoint,
            bucket=settings.object_store_bucket,
            access_key=settings.object_store_access_key,
            secret_key=settings.object_store_secret_key,
            allow_http=settings.object_store_allow_http,
            region=settings.object_store_region,
        )
        ssrf_policy = SsrfPolicy.from_cell_config(
            allow_http=is_local,
            allow_loopback=is_local,
            allow_private_ips=settings.egress_allow_private_ips,
            allowed_hosts=settings.egress_allowed_hosts,
            allowed_cidrs=settings.egress_allowed_cidrs,
        )
        http_client = ResilientHttpClient(
            ssrf_policy=ssrf_policy,
            mtls_config=mtls_config,
        )
        soap_client = SoapMtlsClient(http_client=http_client)
        claim_check_router = ClaimCheckRouter(object_storage)

        gem_repo = DatabaseProviderGlobalEntityMapRepository(db_provider)
        delivery_ledger_repo = DatabaseProviderDeliveryLedgerRepository(db_provider)
        connection_repo = DatabaseProviderConnectionRepository(db_provider)
        sync_run_repo = DatabaseProviderSyncRunRepository(db_provider)
        raw_event_repo = DatabaseProviderRawEventRepository(db_provider)
        secret_provider = (
            MountedSecretsProvider(settings.secrets_dir)
            if settings.secrets_dir is not None and settings.secrets_dir.is_dir()
            else None
        )
        token_cipher = resolve_token_cipher(
            secret_lookup=secret_provider,
            environ=environ,
        )
        oauth2_token_store: DatabaseProviderOAuth2TokenRepository | None = None
        if token_cipher is not None:
            oauth2_token_store = DatabaseProviderOAuth2TokenRepository(
                db_provider, cipher=token_cipher
            )
            oauth2_token_manager = DistributedOAuth2TokenManager.create(
                token_store=oauth2_token_store,
                ssrf_policy=ssrf_policy,
            )
        delivery_executor = TwoPhaseDeliveryExecutor(
            delivery_ledger_repo,
            audit_storage=object_storage,
        )
        kafka_plugin = KafkaBrokerPlugin(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            security=build_kafka_security_config(settings, environ=environ),
            client_id=_unique_client_id(f"{settings.instance_id}-worker-cmd-publisher"),
        )
        broker_pool = ConnectionBrokerPool(ssrf_policy=ssrf_policy)
        command_message_publisher = ConnectionBackedCommandMessagePublisher(
            default_publisher=kafka_plugin.build_publisher(),
            default_publisher_factory=kafka_plugin.build_publisher,
            broker_pool=broker_pool,
            secret_provider=secret_provider,
            oauth2_token_manager=oauth2_token_manager,
            mtls_dir=mtls_dir,
            allow_plaintext_brokers=is_local,
        )

        platform_context = WorkerPlatformContext(
            settings=settings,
            db_provider=db_provider,
            object_storage=object_storage,
            claim_check_router=claim_check_router,
            http_client=http_client,
            soap_client=soap_client,
            connection_repo=connection_repo,
            sync_run_repo=sync_run_repo,
            raw_event_repo=raw_event_repo,
            delivery_ledger_repo=delivery_ledger_repo,
            delivery_executor=delivery_executor,
            gem_repo=gem_repo,
            message_publisher=command_message_publisher,
            secret_provider=secret_provider,
            oauth2_token_manager=oauth2_token_manager,
            environ=environ,
            mtls_configured=mtls_config is not None,
        )

        merged_static_egress: set[str] = set()
        merged_rate_limits: dict[str, float] = {}
        seen_plugin_names: set[str] = set()
        seen_resolvers: set[str] = set()
        for plugin in resolved_plugins:
            clean_plugin_name = plugin.name.strip().lower()
            if not clean_plugin_name:
                raise ValueError("WorkerSolutionPlugin.name must be non-empty.")
            if clean_plugin_name in seen_plugin_names:
                raise ValueError(f"Duplicate WorkerSolutionPlugin '{clean_plugin_name}'.")
            seen_plugin_names.add(clean_plugin_name)
            current_bundle = plugin.build_worker_bundle(platform_context)
            for raw_slug in current_bundle.static_egress_slugs:
                clean_slug = raw_slug.strip().lower()
                egress_task_queue(clean_slug)
                merged_static_egress.add(clean_slug)
            for slug, rps in current_bundle.egress_rate_limits.items():
                clean_slug = slug.strip().lower()
                egress_task_queue(clean_slug)
                if (
                    isinstance(rps, bool)
                    or not isinstance(rps, int | float)
                    or not math.isfinite(float(rps))
                    or float(rps) <= 0.0
                ):
                    raise ValueError(
                        f"Plugin '{current_bundle.plugin_name}' declared invalid egress rate "
                        f"limit for slug '{clean_slug}': {rps!r}."
                    )
                numeric_rps = float(rps)
                if (
                    clean_slug in merged_rate_limits
                    and merged_rate_limits[clean_slug] != numeric_rps
                ):
                    raise ValueError(
                        f"Conflicting egress rate limit for slug '{clean_slug}' across plugins."
                    )
                merged_rate_limits[clean_slug] = numeric_rps
            for trigger_name in current_bundle.stream_correlation_resolvers:
                clean_trigger = trigger_name.strip().lower()
                if not clean_trigger:
                    raise ValueError(
                        f"Plugin '{current_bundle.plugin_name}' registered an empty stream "
                        "correlation trigger."
                    )
                if clean_trigger in seen_resolvers:
                    raise ValueError(
                        f"Duplicate stream correlation resolver for trigger '{clean_trigger}'."
                    )
                seen_resolvers.add(clean_trigger)
            plugin_bundles.append(current_bundle)
            current_bundle = None

        notification_http_client = build_ssrf_pinned_http_client(
            ssrf_policy=ssrf_policy,
            timeout_seconds=10.0,
        )
        notification_renderer = Jinja2TemplateRenderer()

        def _make_notification_uow() -> SqlAlchemyNotificationUnitOfWork:
            return SqlAlchemyNotificationUnitOfWork(db_provider)

        notification_activities = NotificationActivities(
            compile_use_case=CompileNotificationUseCase(
                uow_factory=_make_notification_uow,
                renderer=notification_renderer,
            ),
            deliver_use_case=DeliverNotificationChannelUseCase(
                uow_factory=_make_notification_uow,
                strategies=build_default_channel_strategies(
                    secret_provider=secret_provider,
                    ssrf_policy=ssrf_policy,
                    http_client=notification_http_client,
                ),
                text_scrubber=notification_renderer.scrub_text,
            ),
        )
        notification_retention_service = NotificationRetentionService(
            uow_factory=_make_notification_uow,
        )
    except BaseException:
        teardown: list[tuple[str, Callable[[], Awaitable[None]]]] = []
        if notification_http_client is not None:
            teardown.append(("notification_http_client", notification_http_client.aclose))
        if current_bundle is not None:
            teardown.append((f"plugin:{current_bundle.plugin_name}", current_bundle.aclose))
        for built_bundle in reversed(plugin_bundles):
            teardown.append((f"plugin:{built_bundle.plugin_name}", built_bundle.aclose))
        if command_message_publisher is not None:
            teardown.append(("command_message_publisher", command_message_publisher.aclose))
        if oauth2_token_manager is not None:
            teardown.append(("oauth2_token_manager", oauth2_token_manager.aclose))
        if http_client is not None:
            teardown.append(("http_client", http_client.aclose))
        teardown.append(("db_provider", db_provider.close))
        await _close_resources_safely(teardown)
        raise

    return WorkerDependencies(
        settings=settings,
        db_provider=db_provider,
        object_storage=object_storage,
        http_client=http_client,
        soap_client=soap_client,
        claim_check_router=claim_check_router,
        gem_repo=gem_repo,
        delivery_ledger_repo=delivery_ledger_repo,
        connection_repo=connection_repo,
        secret_provider=secret_provider,
        sync_run_repo=sync_run_repo,
        raw_event_repo=raw_event_repo,
        oauth2_token_store=oauth2_token_store,
        oauth2_token_manager=oauth2_token_manager,
        delivery_executor=delivery_executor,
        broker_pool=broker_pool,
        command_message_publisher=command_message_publisher,
        notification_http_client=notification_http_client,
        notification_activities=notification_activities,
        notification_retention_service=notification_retention_service,
        plugins=resolved_plugins,
        plugin_bundles=tuple(plugin_bundles),
        workflow_catalog=workflow_catalog,
        passthrough_modules=passthrough_modules,
        egress_rate_limits=MappingProxyType(merged_rate_limits),
        static_egress_slugs=tuple(sorted(merged_static_egress)),
        mtls_configured=mtls_config is not None,
    )
