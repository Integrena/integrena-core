"""Connection-driven multi-broker factory and ref-counted publisher pool with SSRF protection."""

from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import json
import os
import re
import secrets
import socket
import weakref
from collections import OrderedDict
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Protocol, TypeIs
from urllib.parse import urlparse

import structlog
from confluent_kafka import KafkaException

from pubsub.adapters.kafka import KafkaBatchConsumer, KafkaMessagePublisher
from pubsub.domain import (
    BrokerScheme,
    KafkaConsumerConfig,
    KafkaProducerConfig,
    KafkaSaslMechanism,
    KafkaSecurityConfig,
    KafkaSecurityProtocol,
)
from pubsub.ports import (
    BatchConsumerPort,
    BatchMessageHandler,
    MessagePublisherPort,
    OAuthTokenProviderPort,
    SchemaValidatorPort,
)
from security import (
    AsyncHostResolverPort,
    AsyncSystemDnsResolver,
    HostResolverPort,
    IpAddress,
    SsrfPolicy,
    evaluate_ip_ssrf_policy,
    is_ambiguous_numeric_hostname,
    normalize_hostname_ascii,
    scrub_string_value,
)
from seedwork import DomainError, Result, TransientError, ValidationError

logger = structlog.get_logger(__name__)

_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")
_FORBIDDEN_BROKER_CHARS_RE = re.compile(r"[\s?#/@\\]")
_MAX_BOOTSTRAP_BROKERS = 10


class BrokerAuthMode(StrEnum):
    """Broker-agnostic transport authentication modes mapped onto native wire security."""

    NONE = "NONE"
    MTLS = "MTLS"
    SASL_PLAINTEXT = "SASL_PLAINTEXT"
    SASL_SSL = "SASL_SSL"


@dataclass(frozen=True)
class BrokerConnectionProfile:
    """Validated, broker-agnostic external connection profile (zero secrets in repr)."""

    connection_id: str
    scheme: str
    endpoints: str
    auth_mode: BrokerAuthMode = BrokerAuthMode.NONE
    sasl_mechanism: str | None = None
    username: str | None = None
    password: str | None = field(default=None, repr=False)
    auth_fingerprint: str | None = field(default=None, repr=False)
    ca_file: str | None = None
    cert_file: str | None = None
    key_file: str | None = None
    key_password: str | None = field(default=None, repr=False)
    client_id_prefix: str = "integrena-ext"

    def __post_init__(self) -> None:
        clean_id = self.connection_id.strip()
        clean_scheme = self.scheme.strip().lower()
        clean_endpoints = self.endpoints.strip()
        clean_prefix = self.client_id_prefix.strip()
        if not clean_id:
            raise ValueError("BrokerConnectionProfile.connection_id must be non-empty")
        if not clean_scheme:
            raise ValueError("BrokerConnectionProfile.scheme must be non-empty")
        if not clean_endpoints:
            raise ValueError("BrokerConnectionProfile.endpoints must be non-empty")
        if not clean_prefix:
            raise ValueError("BrokerConnectionProfile.client_id_prefix must be non-empty")
        object.__setattr__(self, "connection_id", clean_id)
        object.__setattr__(self, "scheme", clean_scheme)
        object.__setattr__(self, "endpoints", clean_endpoints)
        object.__setattr__(self, "client_id_prefix", clean_prefix)
        if self.sasl_mechanism is not None:
            norm_mech = self.sasl_mechanism.strip().upper()
            object.__setattr__(self, "sasl_mechanism", norm_mech or None)

    @property
    def config_fingerprint(self) -> str:
        """SHA-256 over canonical JSON serialization of all connection/auth/secret fields."""
        canonical = json.dumps(
            {
                "scheme": self.scheme,
                "endpoints": self.endpoints,
                "auth_mode": self.auth_mode.value,
                "sasl_mechanism": self.sasl_mechanism,
                "username": self.username,
                "password": self.password,
                "auth_fingerprint": self.auth_fingerprint,
                "ca_file": self.ca_file,
                "cert_file": self.cert_file,
                "key_file": self.key_file,
                "key_password": self.key_password,
                "client_id_prefix": self.client_id_prefix,
            },
            separators=(",", ":"),
            sort_keys=True,
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class BrokerConnectionBuilderPort(Protocol):
    """Open-Closed plugin translating BrokerConnectionProfile -> publisher / consumer."""

    @property
    def scheme(self) -> str: ...

    def build_publisher(
        self,
        profile: BrokerConnectionProfile,
        *,
        schema_validator: SchemaValidatorPort | None = None,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
    ) -> Result[MessagePublisherPort, DomainError]: ...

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
    ) -> Result[BatchConsumerPort, DomainError]: ...


def _unique_external_client_id(prefix: str, connection_id: str) -> str:
    host = socket.gethostname().strip()[:24] or "worker"
    conn_short = re.sub(r"[^A-Za-z0-9_-]+", "", connection_id)[:24] or "conn"
    return f"{prefix}-{conn_short}-{host}-{os.getpid()}-{secrets.token_hex(3)}"


def _build_kafka_security_from_profile(
    profile: BrokerConnectionProfile,
    *,
    oauth_token_provider: OAuthTokenProviderPort | None,
) -> Result[KafkaSecurityConfig, DomainError]:
    protocol_map: dict[BrokerAuthMode, KafkaSecurityProtocol] = {
        BrokerAuthMode.NONE: KafkaSecurityProtocol.PLAINTEXT,
        BrokerAuthMode.MTLS: KafkaSecurityProtocol.SSL,
        BrokerAuthMode.SASL_PLAINTEXT: KafkaSecurityProtocol.SASL_PLAINTEXT,
        BrokerAuthMode.SASL_SSL: KafkaSecurityProtocol.SASL_SSL,
    }
    protocol = protocol_map[profile.auth_mode]
    sasl_mech: KafkaSaslMechanism | None = None
    if profile.sasl_mechanism is not None:
        try:
            sasl_mech = KafkaSaslMechanism(profile.sasl_mechanism)
        except ValueError:
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=f"Unsupported Kafka SASL mechanism '{profile.sasl_mechanism}'.",
                    remediation_hint="Use PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, or OAUTHBEARER.",
                )
            )
    if sasl_mech is KafkaSaslMechanism.OAUTHBEARER and oauth_token_provider is None:
        return Result.fail(
            TransientError(
                code="OAUTH2_TOKEN_MANAGER_UNAVAILABLE",
                message=(
                    f"Connection '{profile.connection_id}' requires OAUTHBEARER but no "
                    "OAuthTokenProviderPort is configured."
                ),
                remediation_hint=(
                    "Configure INTEGRENA_TOKEN_CIPHER_KEY so workers can mint OAUTHBEARER tokens."
                ),
            )
        )
    if profile.auth_mode is BrokerAuthMode.MTLS and (not profile.cert_file or not profile.key_file):
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_CONFIG",
                message=(
                    f"Connection '{profile.connection_id}' uses MTLS but cert_file/key_file are missing."
                ),
                remediation_hint="Mount client.crt and client.key in INTEGRENA_MTLS_DIR.",
            )
        )
    try:
        security = KafkaSecurityConfig(
            protocol=protocol,
            sasl_mechanism=sasl_mech,
            sasl_username=profile.username,
            sasl_password=profile.password,
            ca_file=profile.ca_file,
            cert_file=profile.cert_file,
            key_file=profile.key_file,
            key_password=profile.key_password,
            check_hostname=True,
        )
    except ValueError as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_CONFIG",
                message=f"Invalid Kafka security profile for '{profile.connection_id}': {exc}",
                remediation_hint="Verify auth_mode, SASL mechanism, and mounted TLS bundle.",
            )
        )
    return Result.ok(security)


class KafkaConnectionBuilder(BrokerConnectionBuilderPort):
    """Hardened Kafka connection builder translating BrokerConnectionProfile -> librdkafka."""

    @property
    def scheme(self) -> str:
        return BrokerScheme.KAFKA.value

    def build_publisher(
        self,
        profile: BrokerConnectionProfile,
        *,
        schema_validator: SchemaValidatorPort | None = None,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
    ) -> Result[MessagePublisherPort, DomainError]:
        sec_res = _build_kafka_security_from_profile(
            profile,
            oauth_token_provider=oauth_token_provider,
        )
        if sec_res.is_err:
            return Result.fail(sec_res.unwrap_err())
        try:
            prod_cfg = KafkaProducerConfig(
                bootstrap_servers=profile.endpoints,
                client_id=_unique_external_client_id(
                    profile.client_id_prefix, profile.connection_id
                ),
                security=sec_res.unwrap(),
            )
        except ValueError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=f"Invalid Kafka producer config for '{profile.connection_id}': {exc}",
                    remediation_hint="Verify bootstrap_servers and security parameters.",
                )
            )
        return Result.ok(
            KafkaMessagePublisher(
                prod_cfg,
                schema_validator=schema_validator,
                oauth_token_provider=oauth_token_provider,
            )
        )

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
        sec_res = _build_kafka_security_from_profile(
            profile,
            oauth_token_provider=oauth_token_provider,
        )
        if sec_res.is_err:
            return Result.fail(sec_res.unwrap_err())
        try:
            cons_cfg = KafkaConsumerConfig(
                bootstrap_servers=profile.endpoints,
                group_id=group_id,
                client_id=_unique_external_client_id(
                    profile.client_id_prefix, profile.connection_id
                ),
                max_batch_size=max_batch_size,
                max_batch_wait_ms=max_batch_wait_ms,
                dlq_destination_uri=dlq_destination_uri,
                security=sec_res.unwrap(),
            )
            consumer = KafkaBatchConsumer(
                cons_cfg,
                source_uri=source_uri,
                handler=handler,
                dlq_publisher=dlq_publisher,
                oauth_token_provider=oauth_token_provider,
            )
        except ValueError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=f"Invalid Kafka consumer config for '{profile.connection_id}': {exc}",
                    remediation_hint="Verify source_uri, group_id, bootstrap_servers, and auth config.",
                )
            )
        return Result.ok(consumer)


def _is_async_resolver(
    resolver: AsyncHostResolverPort | HostResolverPort,
) -> TypeIs[AsyncHostResolverPort]:
    return asyncio.iscoroutinefunction(resolver.resolve_ips)


def _parse_broker_host_ports(endpoints: str) -> Result[tuple[tuple[str, int], ...], DomainError]:
    cleaned = endpoints.strip()
    if not cleaned or _CONTROL_CHAR_RE.search(cleaned):
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_CONFIG",
                message="Broker endpoints must be non-empty ASCII host:port pairs without control chars.",
                remediation_hint="Provide comma-separated host:port bootstrap brokers.",
            )
        )
    raw_parts = cleaned.split(",")
    if any(not part.strip() for part in raw_parts):
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_CONFIG",
                message="Broker endpoints must not contain empty comma-separated entries.",
                remediation_hint="Remove trailing or repeated commas from bootstrap_servers.",
            )
        )
    parts = [part.strip() for part in raw_parts]
    if len(parts) > _MAX_BOOTSTRAP_BROKERS:
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_CONFIG",
                message=f"Broker endpoints must contain between 1 and {_MAX_BOOTSTRAP_BROKERS} brokers.",
                remediation_hint="Provide comma-separated host:port bootstrap brokers.",
            )
        )
    parsed_list: list[tuple[str, int]] = []
    for broker in parts:
        if "://" in broker:
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=f"Broker endpoint '{broker}' must not include a URL scheme.",
                    remediation_hint="Use bare host:port format (e.g. 'broker1.example.com:9093').",
                )
            )
        if _FORBIDDEN_BROKER_CHARS_RE.search(broker):
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=(
                        f"Broker endpoint '{broker}' contains forbidden whitespace, query, "
                        "fragment, credential, or path characters."
                    ),
                    remediation_hint="Use bare host:port format (e.g. 'broker1.example.com:9093').",
                )
            )
        try:
            parsed = urlparse(f"tcp://{broker}")
            port = parsed.port
        except ValueError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=f"Invalid broker endpoint '{broker}': {exc}",
                    remediation_hint="Specify valid host:port pairs with port 1..65535.",
                )
            )
        if (
            not parsed.hostname
            or port is None
            or port < 1
            or port > 65535
            or parsed.username is not None
            or parsed.password is not None
            or parsed.path
            or parsed.query
            or parsed.fragment
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=f"Invalid broker endpoint '{broker}'.",
                    remediation_hint="Specify valid host:port pairs without credentials or paths.",
                )
            )
        parsed_list.append((parsed.hostname, port))
    return Result.ok(tuple(parsed_list))


async def validate_broker_endpoints_ssrf(
    endpoints: str,
    *,
    policy: SsrfPolicy,
    resolver: AsyncHostResolverPort | HostResolverPort | None = None,
) -> Result[tuple[tuple[str, int], ...], DomainError]:
    """Validate every bootstrap broker host:port against SsrfPolicy (fail-closed)."""
    parsed_res = _parse_broker_host_ports(endpoints)
    if parsed_res.is_err:
        return Result.fail(parsed_res.unwrap_err())
    brokers = parsed_res.unwrap()

    normalized_allowlist: set[str] = set()
    if policy.allowed_hosts:
        for entry in policy.allowed_hosts:
            norm_entry = normalize_hostname_ascii(entry)
            if norm_entry.is_ok:
                normalized_allowlist.add(norm_entry.unwrap())

    validated: list[tuple[str, int]] = []
    for raw_host, port in brokers:
        host_res = normalize_hostname_ascii(raw_host)
        if host_res.is_err:
            return Result.fail(host_res.unwrap_err())
        hostname = host_res.unwrap()
        if policy.allowed_hosts and hostname not in normalized_allowlist:
            return Result.fail(
                ValidationError(
                    code="SSRF_BLOCKED",
                    message=f"Broker hostname '{hostname}' is not in the configured outbound allowlist.",
                    remediation_hint="Register the external broker hostname in the cell allowlist.",
                )
            )
        ips: tuple[IpAddress, ...]
        try:
            literal_ip = ipaddress.ip_address(hostname)
            ips = (literal_ip,)
        except ValueError:
            if is_ambiguous_numeric_hostname(hostname):
                return Result.fail(
                    ValidationError(
                        code="SSRF_BLOCKED",
                        message=(
                            f"Ambiguous non-standard numeric broker literal '{hostname}' is forbidden."
                        ),
                        remediation_hint="Use canonical IPv4, RFC 5952 IPv6, or a DNS hostname.",
                    )
                )
            try:
                if resolver is None:
                    async_resolver = AsyncSystemDnsResolver(
                        timeout_seconds=policy.dns_timeout_seconds
                    )
                    ips = await async_resolver.resolve_ips(hostname)
                elif _is_async_resolver(resolver):
                    ips = await asyncio.wait_for(
                        resolver.resolve_ips(hostname),
                        timeout=policy.dns_timeout_seconds,
                    )
                else:
                    ips = await asyncio.wait_for(
                        asyncio.to_thread(resolver.resolve_ips, hostname),
                        timeout=policy.dns_timeout_seconds,
                    )
            except (TimeoutError, OSError, ValueError) as exc:
                return Result.fail(
                    TransientError(
                        code="BROKER_DNS_RESOLUTION_FAILED",
                        message=f"Broker DNS resolution failed for '{hostname}': {exc}",
                        remediation_hint=(
                            "Verify private DNS / PrivateLink resolution for the external broker."
                        ),
                    )
                )
        if not ips:
            return Result.fail(
                TransientError(
                    code="BROKER_DNS_RESOLUTION_FAILED",
                    message=f"DNS returned zero IP addresses for broker '{hostname}'.",
                    remediation_hint="Verify DNS A/AAAA records for the external broker.",
                )
            )
        for ip in ips:
            violation = evaluate_ip_ssrf_policy(ip, policy)
            if violation is not None:
                return Result.fail(
                    ValidationError(
                        code="SSRF_BLOCKED",
                        message=(
                            f"External broker '{hostname}' resolved to restricted IP {ip} "
                            f"({violation.value})."
                        ),
                        remediation_hint="Verify external broker endpoints and cell SsrfPolicy.",
                    )
                )
        validated.append((hostname, port))
    return Result.ok(tuple(validated))


@dataclass
class _PooledPublisherEntry:
    connection_id: str
    config_fingerprint: str
    publisher: MessagePublisherPort
    in_flight: int = 0
    retired: bool = False
    closed: bool = False


async def _safe_close_publisher(publisher: MessagePublisherPort, *, connection_id: str) -> None:
    try:
        await publisher.close()
    except Exception as exc:  # noqa: BLE001  # Cleanup boundary must never mask caller outcome
        logger.error(
            "broker_pool_publisher_close_failed",
            connection_id=connection_id,
            error=scrub_string_value(str(exc)),
        )


async def _safe_close_all_entries(entries: Sequence[_PooledPublisherEntry]) -> None:
    if not entries:
        return
    # Schedule all close tasks up-front so mid-loop cancellation cannot leak remaining native handles.
    tasks = [
        asyncio.create_task(
            _safe_close_publisher(entry.publisher, connection_id=entry.connection_id)
        )
        for entry in entries
    ]
    await asyncio.shield(asyncio.gather(*tasks, return_exceptions=True))


class ConnectionBrokerPool:
    """Ref-counted, SSRF-enforced pool caching outbound broker publishers by connection_id.

    Security Boundary Note (L3/L4 Defense-in-Depth):
    ``validate_broker_endpoints_ssrf`` enforces L7 bootstrap-broker SSRF checks prior to
    creating a client. Because native broker clients (e.g. ``librdkafka``) resolve DNS
    independently and follow broker ``MetadataResponse.advertised.listeners``, production
    Utility Cells MUST pair this pool with TLS hostname verification (``check_hostname=True``,
    hardcoded in ``KafkaConnectionBuilder``) AND Kubernetes egress ``NetworkPolicy`` rules
    blocking cloud IMDS (``169.254.169.254/32``, ``fd00:ec2::254/128``) and cell-internal
    control-plane services (PostgreSQL, Temporal, RustFS).
    """

    def __init__(
        self,
        *,
        builders: Sequence[BrokerConnectionBuilderPort] | None = None,
        ssrf_policy: SsrfPolicy | None = None,
        host_resolver: AsyncHostResolverPort | HostResolverPort | None = None,
        max_cached_connections: int = 64,
    ) -> None:
        if isinstance(max_cached_connections, bool) or max_cached_connections <= 0:
            raise ValueError("max_cached_connections must be a positive integer")
        effective_builders = (KafkaConnectionBuilder(),) if builders is None else tuple(builders)
        self._builders: dict[str, BrokerConnectionBuilderPort] = {}
        for builder in effective_builders:
            scheme = builder.scheme.strip().lower()
            if not scheme:
                raise ValueError("BrokerConnectionBuilderPort.scheme must be non-empty")
            if scheme in self._builders:
                raise ValueError(f"Duplicate broker connection builder for scheme '{scheme}'")
            self._builders[scheme] = builder
        self._ssrf_policy = ssrf_policy or SsrfPolicy()
        self._host_resolver = host_resolver
        self._max_cached = max_cached_connections
        self._publishers: OrderedDict[str, _PooledPublisherEntry] = OrderedDict()
        self._pool_lock = asyncio.Lock()
        self._conn_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = (
            weakref.WeakValueDictionary()
        )
        self._closed = False

    def _get_conn_lock(self, connection_id: str) -> asyncio.Lock:
        lock = self._conn_locks.get(connection_id)
        if lock is None:
            lock = asyncio.Lock()
            self._conn_locks[connection_id] = lock
        return lock

    @property
    def cached_connection_ids(self) -> tuple[str, ...]:
        return tuple(self._publishers.keys())

    @asynccontextmanager
    async def acquire_publisher(
        self,
        profile: BrokerConnectionProfile,
        *,
        schema_validator: SchemaValidatorPort | None = None,
        oauth_token_provider: OAuthTokenProviderPort | None = None,
    ) -> AsyncIterator[Result[MessagePublisherPort, DomainError]]:
        """Lease a started publisher safely; retires rotated/evicted handles outside pool lock.

        Note: ``schema_validator`` is bound when a pooled publisher is first built (or rebuilt
        on config rotation); cache hits reuse the existing publisher's validator configuration.
        """
        builder = self._builders.get(profile.scheme)
        if builder is None:
            yield Result.fail(
                ValidationError(
                    code="UNSUPPORTED_BROKER_SCHEME",
                    message=f"No broker connection builder registered for scheme '{profile.scheme}'.",
                    remediation_hint=(
                        f"Register a BrokerConnectionBuilderPort for '{profile.scheme}'."
                    ),
                )
            )
            return

        fingerprint = profile.config_fingerprint
        leased_entry: _PooledPublisherEntry | None = None
        failure: DomainError | None = None
        to_close_now: list[_PooledPublisherEntry] = []
        conn_lock: asyncio.Lock | None = None

        async with self._pool_lock:
            if self._closed:
                failure = TransientError(
                    code="BROKER_POOL_CLOSED",
                    message="ConnectionBrokerPool is closing or closed.",
                    remediation_hint="Retry publication on an active worker instance.",
                )
            else:
                existing = self._publishers.get(profile.connection_id)
                if (
                    existing is not None
                    and not existing.retired
                    and existing.config_fingerprint == fingerprint
                ):
                    self._publishers.move_to_end(profile.connection_id)
                    existing.in_flight += 1
                    leased_entry = existing
                else:
                    conn_lock = self._get_conn_lock(profile.connection_id)

        if failure is not None:
            yield Result.fail(failure)
            return

        if leased_entry is None and conn_lock is not None:
            async with conn_lock:
                async with self._pool_lock:
                    if self._closed:
                        failure = TransientError(
                            code="BROKER_POOL_CLOSED",
                            message="ConnectionBrokerPool is closing or closed.",
                            remediation_hint="Retry publication on an active worker instance.",
                        )
                    else:
                        rechecked = self._publishers.get(profile.connection_id)
                        if (
                            rechecked is not None
                            and not rechecked.retired
                            and rechecked.config_fingerprint == fingerprint
                        ):
                            self._publishers.move_to_end(profile.connection_id)
                            rechecked.in_flight += 1
                            leased_entry = rechecked

                if failure is None and leased_entry is None:
                    ssrf_res = await validate_broker_endpoints_ssrf(
                        profile.endpoints,
                        policy=self._ssrf_policy,
                        resolver=self._host_resolver,
                    )
                    if ssrf_res.is_err:
                        failure = ssrf_res.unwrap_err()
                    else:
                        built_res = builder.build_publisher(
                            profile,
                            schema_validator=schema_validator,
                            oauth_token_provider=oauth_token_provider,
                        )
                        if built_res.is_err:
                            failure = built_res.unwrap_err()
                        else:
                            new_publisher = built_res.unwrap()
                            started = False
                            try:
                                await new_publisher.start()
                                started = True
                            except ValueError as exc:
                                safe_err = scrub_string_value(str(exc))
                                logger.error(
                                    "broker_pool_publisher_config_invalid",
                                    connection_id=profile.connection_id,
                                    scheme=profile.scheme,
                                    error=safe_err,
                                )
                                await asyncio.shield(
                                    _safe_close_publisher(
                                        new_publisher, connection_id=profile.connection_id
                                    )
                                )
                                failure = ValidationError(
                                    code="INVALID_BROKER_CONFIG",
                                    message=(
                                        f"Invalid {profile.scheme} configuration for "
                                        f"'{profile.connection_id}': {safe_err}"
                                    ),
                                    remediation_hint=(
                                        "Verify external broker endpoints, TLS bundle, and SASL config."
                                    ),
                                )
                            except (KafkaException, OSError, TimeoutError, RuntimeError) as exc:
                                safe_err = scrub_string_value(str(exc))
                                logger.error(
                                    "broker_pool_publisher_start_failed",
                                    connection_id=profile.connection_id,
                                    scheme=profile.scheme,
                                    error=safe_err,
                                )
                                await asyncio.shield(
                                    _safe_close_publisher(
                                        new_publisher, connection_id=profile.connection_id
                                    )
                                )
                                failure = TransientError(
                                    code="BROKER_PUBLISHER_START_FAILED",
                                    message=(
                                        f"Failed to start {profile.scheme} publisher for "
                                        f"'{profile.connection_id}': {safe_err}"
                                    ),
                                    remediation_hint=(
                                        "Verify external broker connectivity, TLS bundle, and SASL credentials."
                                    ),
                                )
                            except BaseException:
                                await asyncio.shield(
                                    _safe_close_publisher(
                                        new_publisher, connection_id=profile.connection_id
                                    )
                                )
                                raise

                            if started:
                                new_entry = _PooledPublisherEntry(
                                    connection_id=profile.connection_id,
                                    config_fingerprint=fingerprint,
                                    publisher=new_publisher,
                                    in_flight=1,
                                )
                                close_uninstalled = False
                                async with self._pool_lock:
                                    if self._closed:
                                        close_uninstalled = True
                                    else:
                                        replaced = self._publishers.pop(profile.connection_id, None)
                                        if replaced is not None:
                                            replaced.retired = True
                                            if replaced.in_flight == 0 and not replaced.closed:
                                                replaced.closed = True
                                                to_close_now.append(replaced)

                                        while len(self._publishers) >= self._max_cached:
                                            evict_key = self._select_eviction_key()
                                            evicted = self._publishers.pop(evict_key)
                                            evicted.retired = True
                                            if evicted.in_flight == 0 and not evicted.closed:
                                                evicted.closed = True
                                                to_close_now.append(evicted)

                                        self._publishers[profile.connection_id] = new_entry
                                        leased_entry = new_entry

                                if close_uninstalled:
                                    await asyncio.shield(
                                        _safe_close_publisher(
                                            new_publisher, connection_id=profile.connection_id
                                        )
                                    )
                                    failure = TransientError(
                                        code="BROKER_POOL_CLOSED",
                                        message="ConnectionBrokerPool is closing or closed.",
                                        remediation_hint="Retry publication on an active worker instance.",
                                    )

        if failure is not None:
            yield Result.fail(failure)
            return

        if leased_entry is None:
            yield Result.fail(
                TransientError(
                    code="BROKER_POOL_LEASE_UNAVAILABLE",
                    message=f"Unable to acquire broker publisher lease for '{profile.connection_id}'.",
                    remediation_hint="Retry acquiring the broker publisher.",
                )
            )
            return

        # Enter lease guard immediately so cancellation during stale-publisher close still releases in_flight.
        try:
            if to_close_now:
                await _safe_close_all_entries(to_close_now)
            yield Result.ok(leased_entry.publisher)
        finally:
            # Event-loop atomic counter update (zero awaits before decrementing in_flight).
            leased_entry.in_flight = max(0, leased_entry.in_flight - 1)
            should_close = (
                leased_entry.retired and leased_entry.in_flight == 0 and not leased_entry.closed
            )
            if should_close:
                leased_entry.closed = True
            if should_close:
                await asyncio.shield(
                    _safe_close_publisher(
                        leased_entry.publisher, connection_id=leased_entry.connection_id
                    )
                )

    def _select_eviction_key(self) -> str:
        for conn_id, entry in self._publishers.items():
            if entry.in_flight == 0:
                return conn_id
        return next(iter(self._publishers.keys()))

    async def invalidate(
        self,
        connection_id: str,
        *,
        expected_publisher: MessagePublisherPort | None = None,
    ) -> None:
        """Detach and retire a cached publisher (CAS-guarded when expected_publisher is supplied)."""
        to_close: _PooledPublisherEntry | None = None
        async with self._pool_lock:
            entry = self._publishers.get(connection_id)
            if entry is not None and (
                expected_publisher is None or entry.publisher is expected_publisher
            ):
                self._publishers.pop(connection_id, None)
                entry.retired = True
                if entry.in_flight == 0 and not entry.closed:
                    entry.closed = True
                    to_close = entry
        if to_close is not None:
            await asyncio.shield(
                _safe_close_publisher(to_close.publisher, connection_id=to_close.connection_id)
            )

    async def build_consumer(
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
        """Build a dedicated non-pooled consumer after SSRF/DNS endpoint validation."""
        if self._closed:
            return Result.fail(
                TransientError(
                    code="BROKER_POOL_CLOSED",
                    message="ConnectionBrokerPool is closing or closed.",
                    remediation_hint="Retry building the consumer on an active worker instance.",
                )
            )
        builder = self._builders.get(profile.scheme)
        if builder is None:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_BROKER_SCHEME",
                    message=f"No broker connection builder registered for scheme '{profile.scheme}'.",
                    remediation_hint=(
                        f"Register a BrokerConnectionBuilderPort for '{profile.scheme}'."
                    ),
                )
            )
        ssrf_res = await validate_broker_endpoints_ssrf(
            profile.endpoints,
            policy=self._ssrf_policy,
            resolver=self._host_resolver,
        )
        if ssrf_res.is_err:
            return Result.fail(ssrf_res.unwrap_err())
        if self._closed:
            return Result.fail(
                TransientError(
                    code="BROKER_POOL_CLOSED",
                    message="ConnectionBrokerPool is closing or closed.",
                    remediation_hint="Retry building the consumer on an active worker instance.",
                )
            )
        return builder.build_consumer(
            profile,
            source_uri=source_uri,
            group_id=group_id,
            handler=handler,
            dlq_publisher=dlq_publisher,
            dlq_destination_uri=dlq_destination_uri,
            max_batch_size=max_batch_size,
            max_batch_wait_ms=max_batch_wait_ms,
            oauth_token_provider=oauth_token_provider,
        )

    async def aclose(self) -> None:
        """Retire all cached publishers and flush/close idle handles cleanly outside the lock."""
        to_close: list[_PooledPublisherEntry] = []
        async with self._pool_lock:
            self._closed = True
            entries = list(self._publishers.values())
            self._publishers.clear()
            for entry in entries:
                entry.retired = True
                if entry.in_flight == 0 and not entry.closed:
                    entry.closed = True
                    to_close.append(entry)
        if to_close:
            await _safe_close_all_entries(to_close)
