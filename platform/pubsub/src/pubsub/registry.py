"""URI-scheme BrokerTransportRegistry enabling zero-SDK core with pluggable broker adapters."""

from __future__ import annotations

import re

from canonical import DomainError, Result
from pubsub.ports import (
    BatchConsumerPort,
    BatchMessageHandler,
    BrokerTransportPlugin,
    MessagePublisherPort,
    SchemaValidatorPort,
)
from pubsub.topics import validate_topic_name

_SCHEME_RE = re.compile(r"\A[a-z][a-z0-9+.-]*\Z")


def parse_broker_uri(uri: str) -> Result[tuple[str, str], DomainError]:
    """Parse ``<scheme>://<topic>`` into ``(normalized_scheme, validated_topic)``."""
    raw = uri.strip()
    if "://" not in raw:
        return Result.fail(
            DomainError(
                code="INVALID_BROKER_URI",
                message=f"Broker URI '{uri}' must follow '<scheme>://<topic>' format.",
                remediation_hint="Use an explicit scheme such as 'kafka://events.ingested.v1' or 'memory://test.topic'.",
            )
        )
    scheme_part, topic_part = raw.split("://", 1)
    scheme = scheme_part.strip().lower()
    if not _SCHEME_RE.fullmatch(scheme):
        return Result.fail(
            DomainError(
                code="INVALID_BROKER_SCHEME",
                message=f"Invalid broker URI scheme '{scheme_part}'.",
                remediation_hint="Broker schemes must be lowercase RFC 3986 identifiers (e.g. kafka, memory, amqp).",
            )
        )
    try:
        topic = validate_topic_name(topic_part)
    except ValueError as exc:
        return Result.fail(
            DomainError(
                code="INVALID_TOPIC_NAME",
                message=str(exc),
                remediation_hint="Provide a clean topic identifier matching [A-Za-z0-9._-]{1,249}.",
            )
        )
    return Result.ok((scheme, topic))


class BrokerTransportRegistry:
    """Open-Closed multi-broker registry routing URI schemes to concrete transport plugins."""

    def __init__(self, plugins: tuple[BrokerTransportPlugin, ...] = ()) -> None:
        self._plugins: dict[str, BrokerTransportPlugin] = {}
        for plugin in plugins:
            self.register(plugin)

    def register(self, plugin: BrokerTransportPlugin) -> None:
        scheme = plugin.scheme.strip().lower()
        if not _SCHEME_RE.fullmatch(scheme):
            raise ValueError(f"Invalid broker plugin scheme: '{plugin.scheme}'")
        if scheme in self._plugins:
            raise ValueError(f"Broker plugin for scheme '{scheme}://' is already registered.")
        self._plugins[scheme] = plugin

    @property
    def registered_schemes(self) -> frozenset[str]:
        return frozenset(self._plugins.keys())

    def resolve_plugin(self, uri: str) -> Result[tuple[BrokerTransportPlugin, str], DomainError]:
        parsed = parse_broker_uri(uri)
        if parsed.is_err:
            return Result.fail(parsed.unwrap_err())
        scheme, topic = parsed.unwrap()
        plugin = self._plugins.get(scheme)
        if plugin is None:
            return Result.fail(
                DomainError(
                    code="UNSUPPORTED_BROKER_SCHEME",
                    message=(
                        f"No pubsub broker plugin registered for scheme '{scheme}://' "
                        f"(registered: {sorted(self._plugins.keys())})."
                    ),
                    remediation_hint=(
                        "Use a configured open-protocol scheme (e.g. kafka://, memory://) "
                        "or register the corresponding optional broker plugin package."
                    ),
                )
            )
        return Result.ok((plugin, topic))

    def build_publisher(
        self,
        destination_uri: str,
        *,
        schema_validator: SchemaValidatorPort | None = None,
    ) -> Result[MessagePublisherPort, DomainError]:
        resolved = self.resolve_plugin(destination_uri)
        if resolved.is_err:
            return Result.fail(resolved.unwrap_err())
        plugin, _ = resolved.unwrap()
        try:
            return Result.ok(plugin.build_publisher(schema_validator=schema_validator))
        except ValueError as exc:
            return Result.fail(
                DomainError(
                    code="INVALID_BROKER_CONFIG",
                    message=str(exc),
                    remediation_hint=(
                        "Verify broker URI, bootstrap_servers, client_id, and TLS/SASL settings."
                    ),
                    retryable=False,
                )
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
    ) -> Result[BatchConsumerPort, DomainError]:
        if not group_id.strip():
            return Result.fail(
                DomainError(
                    code="INVALID_CONSUMER_GROUP",
                    message="Consumer group_id must be non-empty.",
                    remediation_hint="Provide a non-blank consumer group_id (e.g. 'storm-workers').",
                    retryable=False,
                )
            )
        if isinstance(max_batch_size, bool) or max_batch_size <= 0 or max_batch_size > 10_000:
            return Result.fail(
                DomainError(
                    code="INVALID_BATCH_SIZE",
                    message="max_batch_size must be between 1 and 10000.",
                    remediation_hint="Configure max_batch_size between 1 and 10000.",
                    retryable=False,
                )
            )
        if isinstance(max_batch_wait_ms, bool) or max_batch_wait_ms <= 0:
            return Result.fail(
                DomainError(
                    code="INVALID_BATCH_WAIT",
                    message="max_batch_wait_ms must be positive.",
                    remediation_hint="Configure max_batch_wait_ms as a positive millisecond integer.",
                    retryable=False,
                )
            )
        if dlq_destination_uri is not None:
            dlq_parsed = parse_broker_uri(dlq_destination_uri)
            if dlq_parsed.is_err:
                return Result.fail(dlq_parsed.unwrap_err())
        resolved = self.resolve_plugin(source_uri)
        if resolved.is_err:
            return Result.fail(resolved.unwrap_err())
        plugin, _ = resolved.unwrap()
        try:
            return Result.ok(
                plugin.build_consumer(
                    source_uri=source_uri,
                    group_id=group_id.strip(),
                    handler=handler,
                    dlq_publisher=dlq_publisher,
                    dlq_destination_uri=dlq_destination_uri,
                    max_batch_size=max_batch_size,
                    max_batch_wait_ms=max_batch_wait_ms,
                )
            )
        except ValueError as exc:
            return Result.fail(
                DomainError(
                    code="INVALID_BROKER_CONFIG",
                    message=str(exc),
                    remediation_hint=(
                        "Verify broker URI, topic length (<=245 for auto-.dlq), client_id, "
                        "and consumer batch timing parameters."
                    ),
                    retryable=False,
                )
            )
