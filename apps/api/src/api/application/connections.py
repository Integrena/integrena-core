"""Co-located CQRS use cases for Self-Service Connections, Entity Discovery, and Master Data Sync."""

from __future__ import annotations

import asyncio
import ipaddress
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from urllib.parse import urlparse

import structlog

from api.ports import (
    AuthenticatedOperator,
    ConnectionHealthDto,
    ConnectionHealthPort,
    ConnectionSyncOrchestratorPort,
    OpsStorePort,
)
from audit import (
    OperatorAuditEntry,
    PlatformAuditAction,
)
from connections import (
    BrokerSaslMechanism,
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionsIdPrefix,
    ConnectionSpec,
    ConnectionStatus,
    ConnectionTestStatus,
    DiscoveredEntitySchema,
    EntityDiscoveryPort,
    ResolvedConnectionAuth,
    SyncFromWindow,
    SyncMode,
    SyncRun,
    SyncRunRepositoryPort,
    SyncStrategy,
    SyncTriggerType,
    resolve_broker_connection_auth,
    resolve_connection_auth,
    validate_connection_endpoint_format,
)
from energy_canonical import (
    CanonicalSyncEntityType,
    ConnectionCategory,
)
from http_client import (
    HttpAuthExpiredError,
    OAuth2TokenManagerPort,
    OAuth2TokenStorePort,
    validate_endpoint_url_format,
)
from secret_store import SecretProviderPort
from security import (
    AsyncSystemDnsResolver,
    IpAddress,
    SsrfPolicy,
    evaluate_ip_ssrf_policy,
    is_ambiguous_numeric_hostname,
    normalize_hostname_ascii,
    scrub_string_value,
)
from seedwork import (
    UNSET,
    ConflictError,
    DomainError,
    InternalError,
    JsonDict,
    NotFoundError,
    RateLimitedError,
    Result,
    TransientError,
    UnsetType,
    UpstreamFailureError,
    ValidationError,
    generate_id,
)

logger = structlog.get_logger(__name__)


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _require_aware_now(clock: Callable[[], datetime]) -> Result[datetime, DomainError]:
    ts = clock()
    if ts.tzinfo is None or ts.utcoffset() is None:
        return Result.fail(
            ValidationError(
                code="NAIVE_TIMESTAMP",
                message="Clock timestamp must be timezone-aware UTC.",
                remediation_hint="Configure a UTC-aware clock provider.",
            )
        )
    return Result.ok(ts.astimezone(UTC))


def _schedule_id_for(connection_id: str, entity_id: str) -> str:
    return f"sync-sched-{connection_id}-{entity_id}"


@dataclass(frozen=True)
class ConnectorCatalogItemDto:
    """Declarative connector blueprint shown in the Connections Hub Connector Directory."""

    vendor: str
    name: str
    category: ConnectionCategory
    protocol: ConnectionProtocol
    description: str
    default_auth_type: ConnectionAuthType
    supports_discovery: bool = True
    supports_webhooks: bool = True
    sample_endpoint_url: str = ""


CONNECTOR_DIRECTORY_CATALOG: tuple[ConnectorCatalogItemDto, ...] = (
    ConnectorCatalogItemDto(
        vendor="landis_gyr",
        name="Landis+Gyr Command Center HES",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        description="Smart-meter interval extracts, on-demand reads, and remote connect/disconnect.",
        default_auth_type=ConnectionAuthType.MTLS,
        sample_endpoint_url="https://landis-gyr.utility.internal/api",
    ),
    ConnectorCatalogItemDto(
        vendor="itron",
        name="Itron OpenWay Collection Engine",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.SOAP,
        description="MultiSpeak SOAP 1.1/1.2 collection engine for AMI intervals and outage pings.",
        default_auth_type=ConnectionAuthType.MTLS,
        sample_endpoint_url="https://itron-openway.utility.internal/soap",
    ),
    ConnectorCatalogItemDto(
        vendor="zonos",
        name="Zonos AMI Head-End System",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        description="High-throughput REST HES for urban AMI meter fleets and outage telemetry.",
        default_auth_type=ConnectionAuthType.OAUTH2_CC,
        sample_endpoint_url="https://zonos.utility.internal/api",
    ),
    ConnectorCatalogItemDto(
        vendor="siemens",
        name="Siemens EnergyIP HES",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        description="Enterprise smart-grid HES for commercial & industrial interval metering.",
        default_auth_type=ConnectionAuthType.OAUTH2_CC,
        sample_endpoint_url="https://energyip.utility.internal/api",
    ),
    ConnectorCatalogItemDto(
        vendor="sensus",
        name="Sensus FlexNet HES",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        description="Two-way RF AMI collection engine for electric, water, and gas endpoints.",
        default_auth_type=ConnectionAuthType.MTLS,
        sample_endpoint_url="https://flexnet.utility.internal/api",
    ),
    ConnectorCatalogItemDto(
        vendor="oracle_mdm",
        name="Oracle Utilities Meter Data Management",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.REST,
        description="Validated interval reading delivery and master meter directory.",
        default_auth_type=ConnectionAuthType.OAUTH2_CC,
        sample_endpoint_url="https://oracle-mdm.utility.internal/api",
    ),
    ConnectorCatalogItemDto(
        vendor="itron_ee",
        name="Itron Enterprise Edition (IEE) MDM",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.SOAP,
        description="SOAP/XML meter data delivery and enterprise validation acknowledgments.",
        default_auth_type=ConnectionAuthType.MTLS,
        sample_endpoint_url="https://itron-ee.utility.internal/soap",
    ),
    ConnectorCatalogItemDto(
        vendor="sap_isu",
        name="SAP IS-U / S/4HANA Utilities ERP",
        category=ConnectionCategory.ERP,
        protocol=ConnectionProtocol.REST,
        description="Authoritative Meter Assets, Service Orders, and Work Orders master data sync.",
        default_auth_type=ConnectionAuthType.OAUTH2_CC,
        sample_endpoint_url="https://sap-isu.utility.internal/api",
    ),
    ConnectorCatalogItemDto(
        vendor="utility_oms",
        name="Utility Outage Management System (OMS)",
        category=ConnectionCategory.OMS,
        protocol=ConnectionProtocol.REST,
        description="Real-time feeder/transformer outage alerts and restoration dispatch.",
        default_auth_type=ConnectionAuthType.API_KEY,
        sample_endpoint_url="https://oms.utility.internal/api",
    ),
    ConnectorCatalogItemDto(
        vendor="generic_rest",
        name="HTTP / REST API",
        category=ConnectionCategory.GENERIC,
        protocol=ConnectionProtocol.REST,
        description="Connect any custom CIS, GIS, or partner system via REST API and entity discovery.",
        default_auth_type=ConnectionAuthType.API_KEY,
        sample_endpoint_url="https://api.utility.internal",
    ),
    ConnectorCatalogItemDto(
        vendor="kafka",
        name="Apache Kafka / Redpanda",
        category=ConnectionCategory.MESSAGING,
        protocol=ConnectionProtocol.KAFKA,
        description="Distributed event streaming broker for high-throughput outage telemetry and async MDM/HES command buses.",
        default_auth_type=ConnectionAuthType.NONE,
        supports_discovery=False,
        supports_webhooks=False,
        sample_endpoint_url="redpanda:9092",
    ),
    ConnectorCatalogItemDto(
        vendor="sftp",
        name="SFTP File Gateway",
        category=ConnectionCategory.GATEWAY,
        protocol=ConnectionProtocol.SFTP,
        description="Secure SSH File Transfer Protocol gateway for utility batch drops, billing extracts, and interval files.",
        default_auth_type=ConnectionAuthType.BASIC,
        supports_discovery=False,
        supports_webhooks=False,
        sample_endpoint_url="sftp://files.utility.internal:22/drops",
    ),
    ConnectorCatalogItemDto(
        vendor="webhook",
        name="Webhook Gateway",
        category=ConnectionCategory.GATEWAY,
        protocol=ConnectionProtocol.WEBHOOK,
        description="Passive inbound HTTP ingress gateway receiving multiplexed DATA sync pushes and COMMAND workflow triggers.",
        default_auth_type=ConnectionAuthType.HMAC,
        supports_discovery=False,
        supports_webhooks=True,
        sample_endpoint_url="https://api.utility.internal/api/v1/ingress/partner",
    ),
)


@dataclass(frozen=True)
class ActiveConnectionSummaryDto:
    """Active connection card summary merging persisted spec, entity counts, and live health."""

    connection: ConnectionSpec
    entity_count: int
    enabled_entity_count: int
    total_records_synced: int
    last_synced_at_utc: datetime | None
    health: ConnectionHealthDto | None = None


@dataclass(frozen=True)
class ConnectionDetailDto:
    """Complete detail payload for the Connection Detail workspace."""

    connection: ConnectionSpec
    entities: tuple[ConnectionEntityConfig, ...]
    recent_runs: tuple[SyncRun, ...]
    health: ConnectionHealthDto | None = None


@dataclass(frozen=True)
class ConnectionTestResultDto:
    """Result of an on-demand live endpoint reachability test."""

    connection: ConnectionSpec
    status: ConnectionTestStatus
    detail: str
    tested_at_utc: datetime


@dataclass(frozen=True)
class DiscoveredEntitySelectionDto:
    """Discovered entity annotated with whether it is already configured on the connection."""

    schema: DiscoveredEntitySchema
    already_selected: bool


@dataclass(frozen=True)
class CreateConnectionCommand:
    slug: str
    name: str
    category: ConnectionCategory
    vendor: str
    protocol: ConnectionProtocol
    endpoint_url: str
    auth_type: ConnectionAuthType = ConnectionAuthType.NONE
    secret_ref: str | None = None
    mtls_cert_path: str | None = None
    public_config_json: JsonDict | None = None


@dataclass(frozen=True)
class UpdateConnectionCommand:
    connection_id: str
    name: str | None = None
    endpoint_url: str | None = None
    auth_type: ConnectionAuthType | None = None
    secret_ref: str | UnsetType | None = UNSET
    mtls_cert_path: str | UnsetType | None = UNSET
    status: ConnectionStatus | None = None
    public_config_json: JsonDict | None = None


@dataclass(frozen=True)
class UpsertConnectionEntityInput:
    source_entity_name: str
    canonical_entity_type: CanonicalSyncEntityType | str | None = None
    is_enabled: bool = True
    sync_mode: SyncMode = SyncMode.MANUAL
    sync_strategy: SyncStrategy | None = None
    sync_from: SyncFromWindow | None = None
    sync_from_at_utc: datetime | None = None
    schedule_interval: str | None = None
    schema_json: JsonDict | None = None


@dataclass(frozen=True)
class SaveConnectionEntitiesCommand:
    connection_id: str
    entities: tuple[UpsertConnectionEntityInput, ...]


@dataclass(frozen=True)
class TriggerEntitySyncCommand:
    connection_id: str
    entity_id: str
    sync_strategy: SyncStrategy | None = None


@dataclass(frozen=True)
class RemoveConnectionEntityCommand:
    connection_id: str
    entity_id: str


class EntityStopScope(StrEnum):
    """Controls whether stopping an entity cancels runs only or clears its recurring schedule."""

    RUNS_ONLY = "RUNS_ONLY"
    RUNS_AND_SCHEDULE = "RUNS_AND_SCHEDULE"


@dataclass(frozen=True)
class StopEntitySyncCommand:
    connection_id: str
    entity_id: str
    scope: EntityStopScope = EntityStopScope.RUNS_AND_SCHEDULE


@dataclass(frozen=True)
class StopEntitySyncResultDto:
    entity: ConnectionEntityConfig
    canceled_run_ids: tuple[str, ...]
    schedule_cleared: bool


@dataclass(frozen=True)
class ResetEntityCheckpointCommand:
    connection_id: str
    entity_id: str
    reason: str


@dataclass(frozen=True)
class ListConnectionRunsQuery:
    connection_id: str
    limit: int = 50
    offset: int = 0


@dataclass(frozen=True)
class ListEntityRunsQuery:
    connection_id: str
    entity_id: str
    limit: int = 50
    offset: int = 0


_ALLOWED_KAFKA_SASL_MECHANISMS: frozenset[str] = frozenset(m.value for m in BrokerSaslMechanism)
_LOCAL_KAFKA_VALIDATION_CODES: frozenset[str] = frozenset(
    {
        "PLAINTEXT_BROKER_FORBIDDEN",
        "UNSUPPORTED_BROKER_AUTH_TYPE",
        "INVALID_BROKER_CONFIG",
        "MISSING_SECRET_REF",
        "INVALID_MTLS_CERT_PATH",
    }
)


def _effective_allow_http(*, allow_http: bool, ssrf_policy: SsrfPolicy | None) -> bool:
    return ssrf_policy.allow_http if ssrf_policy is not None else allow_http


def _effective_ssrf_policy(
    *,
    allow_http: bool,
    ssrf_policy: SsrfPolicy | None,
    dns_timeout_seconds: float | None = None,
) -> SsrfPolicy:
    if ssrf_policy is not None:
        if (
            dns_timeout_seconds is not None
            and dns_timeout_seconds != ssrf_policy.dns_timeout_seconds
        ):
            return replace(ssrf_policy, dns_timeout_seconds=dns_timeout_seconds)
        return ssrf_policy
    return SsrfPolicy(
        allow_private_ips=allow_http,
        allow_loopback=allow_http,
        allow_http=allow_http,
        dns_timeout_seconds=dns_timeout_seconds if dns_timeout_seconds is not None else 5.0,
    )


def _validate_ssrf_hostname_and_literal(
    host: str,
    *,
    policy: SsrfPolicy,
) -> Result[tuple[str, IpAddress | None], DomainError]:
    norm_res = normalize_hostname_ascii(host)
    if norm_res.is_err:
        return Result.fail(norm_res.unwrap_err())
    clean_host = norm_res.unwrap()
    if not policy.allow_loopback and (
        clean_host == "localhost" or clean_host.endswith(".localhost")
    ):
        return Result.fail(
            ValidationError(
                code="SSRF_BLOCKED",
                message=f"Loopback hostname '{clean_host}' is forbidden in non-local Utility Cells.",
                remediation_hint="Use the utility's routable internal/VPC hostname.",
            )
        )
    if policy.allowed_hosts:
        normalized_allowlist: set[str] = set()
        for entry in policy.allowed_hosts:
            entry_res = normalize_hostname_ascii(entry)
            if entry_res.is_ok:
                normalized_allowlist.add(entry_res.unwrap())
        if clean_host not in normalized_allowlist:
            return Result.fail(
                ValidationError(
                    code="SSRF_BLOCKED",
                    message=f"Hostname '{clean_host}' is not in the configured outbound allowlist.",
                    remediation_hint="Register the utility endpoint hostname in the cell allowlist.",
                )
            )
    try:
        literal_ip: IpAddress | None = ipaddress.ip_address(clean_host)
    except ValueError:
        literal_ip = None
    if literal_ip is None and is_ambiguous_numeric_hostname(clean_host):
        return Result.fail(
            ValidationError(
                code="SSRF_BLOCKED",
                message=f"Ambiguous non-standard numeric IP literal '{clean_host}' is forbidden.",
                remediation_hint="Use canonical dotted-quad IPv4, RFC 5952 IPv6, or a DNS hostname.",
            )
        )
    if literal_ip is not None:
        violation = evaluate_ip_ssrf_policy(literal_ip, policy)
        if violation is not None:
            return Result.fail(
                ValidationError(
                    code="SSRF_BLOCKED",
                    message=f"Endpoint IP '{literal_ip}' is forbidden ({violation.value}).",
                    remediation_hint="Do not target loopback, link-local, or cloud metadata IPs.",
                )
            )
    return Result.ok((clean_host, literal_ip))


def _check_ssrf_hostname(
    host: str,
    *,
    allow_http: bool = False,
    ssrf_policy: SsrfPolicy | None = None,
) -> DomainError | None:
    policy = _effective_ssrf_policy(allow_http=allow_http, ssrf_policy=ssrf_policy)
    res = _validate_ssrf_hostname_and_literal(host, policy=policy)
    return res.unwrap_err() if res.is_err else None


def _validate_kafka_create_or_update_policy(
    protocol: ConnectionProtocol,
    auth_type: ConnectionAuthType,
    public_config_json: JsonDict | None,
    *,
    allow_http: bool,
) -> Result[None, DomainError]:
    """Enforce cell plaintext-broker and SASL mechanism policy at Create/Update time."""
    if protocol is not ConnectionProtocol.KAFKA:
        return Result.ok(None)
    if not allow_http and auth_type in (
        ConnectionAuthType.NONE,
        ConnectionAuthType.SASL_PLAINTEXT,
    ):
        return Result.fail(
            ValidationError(
                code="PLAINTEXT_BROKER_FORBIDDEN",
                message=(
                    f"Plaintext Kafka auth_type '{auth_type.value}' is forbidden in non-local Utility Cells."
                ),
                remediation_hint=("Use MTLS or SASL_SSL for staging/production Kafka connections."),
            )
        )
    if public_config_json is not None and "sasl_mechanism" in public_config_json:
        raw_mech = public_config_json.get("sasl_mechanism")
        if raw_mech is not None and (
            not isinstance(raw_mech, str)
            or raw_mech.strip().upper() not in _ALLOWED_KAFKA_SASL_MECHANISMS
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=(
                        "public_config_json.sasl_mechanism must be one of "
                        "PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, or OAUTHBEARER."
                    ),
                    remediation_hint=(
                        "Specify a supported Kafka SASL mechanism in public_config_json."
                    ),
                )
            )
    return Result.ok(None)


def _validate_connection_url(
    url: str,
    *,
    allow_http: bool,
    protocol: ConnectionProtocol = ConnectionProtocol.REST,
    ssrf_policy: SsrfPolicy | None = None,
) -> Result[str, DomainError]:
    effective_allow_http = _effective_allow_http(allow_http=allow_http, ssrf_policy=ssrf_policy)
    if protocol in (ConnectionProtocol.KAFKA, ConnectionProtocol.SFTP):
        fmt_res = validate_connection_endpoint_format(protocol, url)
        if fmt_res.is_err:
            return Result.fail(fmt_res.unwrap_err())
        cleaned = fmt_res.unwrap()
        if protocol is ConnectionProtocol.KAFKA:
            for broker in cleaned.split(","):
                host = broker.rsplit(":", 1)[0]
                ssrf_err = _check_ssrf_hostname(
                    host,
                    allow_http=effective_allow_http,
                    ssrf_policy=ssrf_policy,
                )
                if ssrf_err is not None:
                    return Result.fail(ssrf_err)
        else:
            parsed_sftp = urlparse(
                cleaned if cleaned.lower().startswith("sftp://") else f"sftp://{cleaned}"
            )
            ssrf_err = _check_ssrf_hostname(
                parsed_sftp.hostname or "",
                allow_http=effective_allow_http,
                ssrf_policy=ssrf_policy,
            )
            if ssrf_err is not None:
                return Result.fail(ssrf_err)
        return Result.ok(cleaned)

    try:
        cleaned = validate_endpoint_url_format(url, field_name="endpoint_url")
    except ValueError as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_ENDPOINT_URL",
                message=str(exc),
                remediation_hint="Provide a valid URL (e.g. https://hes.utility.internal/api).",
            )
        )
    if not effective_allow_http and cleaned.lower().startswith("http://"):
        return Result.fail(
            ValidationError(
                code="INVALID_ENDPOINT_URL",
                message="Non-local utility connections must use HTTPS.",
                remediation_hint="Change the endpoint scheme from http:// to https://.",
            )
        )
    parsed = urlparse(cleaned)
    ssrf_err = _check_ssrf_hostname(
        parsed.hostname or "",
        allow_http=effective_allow_http,
        ssrf_policy=ssrf_policy,
    )
    if ssrf_err is not None:
        return Result.fail(ssrf_err)
    return Result.ok(cleaned)


async def _probe_tcp_endpoint(
    host: str,
    port: int,
    *,
    allow_http: bool = False,
    ssrf_policy: SsrfPolicy | None = None,
    timeout_seconds: float = 5.0,
) -> Result[str, DomainError]:
    """Perform an SSRF-checked, DNS-pinned non-blocking TCP connectivity probe for Kafka or SFTP."""
    effective_policy = _effective_ssrf_policy(
        allow_http=allow_http,
        ssrf_policy=ssrf_policy,
        dns_timeout_seconds=timeout_seconds,
    )
    host_res = _validate_ssrf_hostname_and_literal(host, policy=effective_policy)
    if host_res.is_err:
        return Result.fail(host_res.unwrap_err())
    clean_host, literal_ip = host_res.unwrap()
    resolved_ips: tuple[IpAddress, ...]
    if literal_ip is not None:
        resolved_ips = (literal_ip,)
    else:
        try:
            resolved_ips = await AsyncSystemDnsResolver(
                timeout_seconds=effective_policy.dns_timeout_seconds
            ).resolve_ips(clean_host)
        except (TimeoutError, OSError, ValueError) as exc:
            logger.exception(
                "tcp_probe_dns_resolution_failed",
                host=clean_host,
                port=port,
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                TransientError(
                    code="TCP_DNS_RESOLUTION_FAILED",
                    message=f"DNS resolution failed for {clean_host}:{port}.",
                    remediation_hint="Verify internal DNS records and host connectivity.",
                )
            )
    if not resolved_ips:
        return Result.fail(
            TransientError(
                code="TCP_DNS_RESOLUTION_FAILED",
                message=f"DNS returned zero IP addresses for '{clean_host}'.",
                remediation_hint="Verify DNS A/AAAA records for the endpoint.",
            )
        )
    for resolved_ip in resolved_ips:
        violation = evaluate_ip_ssrf_policy(resolved_ip, effective_policy)
        if violation is not None:
            logger.error(
                "tcp_probe_ssrf_blocked",
                host=clean_host,
                port=port,
                reason=violation.value,
            )
            return Result.fail(
                ValidationError(
                    code="SSRF_BLOCKED",
                    message=(
                        f"TCP probe target '{clean_host}' resolved to a restricted IP "
                        f"({violation.value})."
                    ),
                    remediation_hint="Do not target cloud metadata, link-local, or disallowed IPs.",
                )
            )
    pinned_ip = str(resolved_ips[0])
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(pinned_ip, port),
            timeout=timeout_seconds,
        )
        _ = reader
        writer.close()
        await writer.wait_closed()
        return Result.ok(f"TCP reachability verified for {clean_host}:{port}.")
    except (OSError, TimeoutError) as exc:
        logger.exception(
            "tcp_probe_connect_failed",
            host=clean_host,
            port=port,
            error=scrub_string_value(str(exc)),
        )
        return Result.fail(
            TransientError(
                code="TCP_ENDPOINT_UNREACHABLE",
                message=f"Could not connect to {clean_host}:{port}.",
                remediation_hint="Verify host, port, firewall rules, and broker/SFTP service status.",
            )
        )


def _validate_cert_root_containment(
    mtls_cert_path: str | None,
    *,
    allowed_cert_root: Path | None,
) -> Result[None, DomainError]:
    """Verify a validated relative mTLS cert path remains strictly under ``allowed_cert_root``."""
    if mtls_cert_path is None or allowed_cert_root is None:
        return Result.ok(None)
    root_resolved = allowed_cert_root.resolve(strict=False)
    candidate_resolved = (root_resolved / mtls_cert_path).resolve(strict=False)
    if not candidate_resolved.is_relative_to(root_resolved):
        return Result.fail(
            ValidationError(
                code="INVALID_MTLS_CERT_PATH",
                message="mTLS certificate path escapes the configured mTLS root directory.",
                remediation_hint="Provide a relative path inside the cell's mounted mTLS directory.",
            )
        )
    return Result.ok(None)


def _store_unavailable() -> DomainError:
    return TransientError(
        code="CONNECTIONS_STORE_UNAVAILABLE",
        message="Connections persistence store is not configured on this API runtime.",
        remediation_hint="Wire ConnectionRepositoryPort on ApiRuntime before serving requests.",
    )


def _match_health(
    conn: ConnectionSpec,
    health_items: tuple[ConnectionHealthDto, ...],
) -> ConnectionHealthDto | None:
    for item in health_items:
        if item.connection_id == conn.slug or item.connection_id == conn.id:
            return item
    for item in health_items:
        if item.vendor.lower() == conn.vendor.lower() and item.endpoint_url.rstrip(
            "/"
        ) == conn.endpoint_url.rstrip("/"):
            return item
    return None


async def _append_audit(
    ops_store: OpsStorePort | None,
    *,
    operator: AuthenticatedOperator,
    action: PlatformAuditAction,
    resource_type: str,
    resource_id: str,
    reason: str,
    metadata: Mapping[str, str] | None = None,
    now: datetime,
) -> Result[None, DomainError]:
    if ops_store is None:
        return Result.fail(
            TransientError(
                code="AUDIT_STORE_UNAVAILABLE",
                message="Audit log store is unavailable; refusing unaudited connection mutation.",
                remediation_hint="Wire OpsStorePort on ApiRuntime before mutating connections.",
            )
        )
    entry = OperatorAuditEntry.create(
        actor_subject=operator.subject,
        action=action,
        resource_type=resource_type,
        resource_id=resource_id,
        reason=reason,
        metadata={**operator.audit_context_metadata(), **(metadata or {})},
        created_at_utc=now,
    )
    audit_res = await ops_store.append_audit_log(entry)
    if audit_res.is_err:
        audit_err = audit_res.unwrap_err()
        logger.error(
            "connection_audit_append_failed",
            action=action.value,
            resource_type=resource_type,
            resource_id=resource_id,
            error_code=audit_err.code,
            error_message=scrub_string_value(audit_err.message),
        )
        return Result.fail(audit_err)
    return Result.ok(None)


class ListConnectorCatalogUseCase:
    """Return the static, typed Connector Directory Cards available in this cell."""

    def execute(self) -> tuple[ConnectorCatalogItemDto, ...]:
        return CONNECTOR_DIRECTORY_CATALOG


class ListConnectionsUseCase:
    """List all active DB-managed connections enriched with entity counts & live mTLS health."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        connection_health: ConnectionHealthPort | None = None,
    ) -> None:
        self._repo = connection_repo
        self._health = connection_health

    async def execute(self) -> Result[tuple[ActiveConnectionSummaryDto, ...], DomainError]:
        if self._repo is None:
            return Result.fail(_store_unavailable())
        connections = await self._repo.list_connections()
        all_entities = await self._repo.list_all_entities()
        entities_by_conn: dict[str, list[ConnectionEntityConfig]] = {}
        for entity in all_entities:
            entities_by_conn.setdefault(entity.connection_id, []).append(entity)
        health_items: tuple[ConnectionHealthDto, ...] = (
            await self._health.list_connection_health() if self._health is not None else ()
        )
        summaries: list[ActiveConnectionSummaryDto] = []
        for conn in connections:
            entities = entities_by_conn.get(conn.id, [])
            enabled = sum(1 for e in entities if e.is_enabled)
            total_synced = sum(e.total_records_synced for e in entities)
            synced_timestamps = [
                e.last_synced_at_utc for e in entities if e.last_synced_at_utc is not None
            ]
            last_synced = max(synced_timestamps) if synced_timestamps else None
            summaries.append(
                ActiveConnectionSummaryDto(
                    connection=conn,
                    entity_count=len(entities),
                    enabled_entity_count=enabled,
                    total_records_synced=total_synced,
                    last_synced_at_utc=last_synced,
                    health=_match_health(conn, health_items),
                )
            )
        return Result.ok(tuple(summaries))


class GetConnectionDetailUseCase:
    """Fetch a single connection with its configured entities, recent sync runs, and live health."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        sync_run_repo: SyncRunRepositoryPort | None,
        connection_health: ConnectionHealthPort | None = None,
    ) -> None:
        self._repo = connection_repo
        self._runs = sync_run_repo
        self._health = connection_health

    async def execute(self, connection_id: str) -> Result[ConnectionDetailDto, DomainError]:
        if self._repo is None:
            return Result.fail(_store_unavailable())
        conn = await self._repo.get_by_id(connection_id)
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{connection_id}' was not found.",
                    remediation_hint="Verify the connection ID and try again.",
                )
            )
        entities = tuple(await self._repo.list_entities(conn.id))
        runs = (
            tuple(await self._runs.list_runs_by_connection(conn.id, limit=25, offset=0))
            if self._runs is not None
            else ()
        )
        health_items = (
            await self._health.list_connection_health() if self._health is not None else ()
        )
        return Result.ok(
            ConnectionDetailDto(
                connection=conn,
                entities=entities,
                recent_runs=runs,
                health=_match_health(conn, health_items),
            )
        )


class CreateConnectionUseCase:
    """Create a new utility endpoint connection (SSRF URL checked, secret_ref only, audited)."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        ops_store: OpsStorePort | None = None,
        allow_http_endpoints: bool = False,
        allowed_cert_root: Path | None = None,
        ssrf_policy: SsrfPolicy | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._repo = connection_repo
        self._ops_store = ops_store
        self._allow_http = allow_http_endpoints
        self._allowed_cert_root = allowed_cert_root
        self._ssrf_policy = ssrf_policy
        self._clock = clock

    async def execute(
        self,
        cmd: CreateConnectionCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[ConnectionSpec, DomainError]:
        if self._repo is None:
            return Result.fail(_store_unavailable())

        url_res = _validate_connection_url(
            cmd.endpoint_url,
            allow_http=self._allow_http,
            protocol=cmd.protocol,
            ssrf_policy=self._ssrf_policy,
        )
        if url_res.is_err:
            return Result.fail(url_res.unwrap_err())

        existing = await self._repo.get_by_slug(cmd.slug.strip().lower())
        if existing is not None:
            return Result.fail(
                ConflictError(
                    code="CONNECTION_SLUG_EXISTS",
                    message=f"A connection with slug '{existing.slug}' already exists.",
                    remediation_hint="Choose a distinct connection slug.",
                )
            )

        now_res = _require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        spec_res = ConnectionSpec.create(
            slug=cmd.slug,
            name=cmd.name,
            category=cmd.category,
            vendor=cmd.vendor,
            protocol=cmd.protocol,
            endpoint_url=url_res.unwrap(),
            auth_type=cmd.auth_type,
            secret_ref=cmd.secret_ref,
            mtls_cert_path=cmd.mtls_cert_path,
            public_config_json=cmd.public_config_json,
            now_utc=now,
        )
        if spec_res.is_err:
            return Result.fail(spec_res.unwrap_err())
        spec = spec_res.unwrap()
        kafka_policy_res = _validate_kafka_create_or_update_policy(
            spec.protocol,
            spec.auth_type,
            spec.public_config_json,
            allow_http=_effective_allow_http(
                allow_http=self._allow_http,
                ssrf_policy=self._ssrf_policy,
            ),
        )
        if kafka_policy_res.is_err:
            return Result.fail(kafka_policy_res.unwrap_err())
        cert_root_res = _validate_cert_root_containment(
            spec.mtls_cert_path, allowed_cert_root=self._allowed_cert_root
        )
        if cert_root_res.is_err:
            return Result.fail(cert_root_res.unwrap_err())

        audit_res = await _append_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.CONNECTION_CREATE,
            resource_type="connection",
            resource_id=spec.id,
            reason=f"Created {spec.category} connection '{spec.name}' ({spec.vendor})",
            metadata={"slug": spec.slug, "vendor": spec.vendor},
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        saved_res = await self._repo.save_connection(spec)
        if saved_res.is_err:
            return Result.fail(saved_res.unwrap_err())
        return Result.ok(saved_res.unwrap())


class UpdateConnectionUseCase:
    """Update endpoint settings on an existing utility connection."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        ops_store: OpsStorePort | None = None,
        oauth2_token_store: OAuth2TokenStorePort | None = None,
        allow_http_endpoints: bool = False,
        allowed_cert_root: Path | None = None,
        ssrf_policy: SsrfPolicy | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._repo = connection_repo
        self._ops_store = ops_store
        self._oauth2_token_store = oauth2_token_store
        self._allow_http = allow_http_endpoints
        self._allowed_cert_root = allowed_cert_root
        self._ssrf_policy = ssrf_policy
        self._clock = clock

    async def execute(
        self,
        cmd: UpdateConnectionCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[ConnectionSpec, DomainError]:
        if self._repo is None:
            return Result.fail(_store_unavailable())
        existing = await self._repo.get_by_id(cmd.connection_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{cmd.connection_id}' was not found.",
                    remediation_hint="Verify the connection ID.",
                )
            )
        next_url = existing.endpoint_url
        if cmd.endpoint_url is not None:
            url_res = _validate_connection_url(
                cmd.endpoint_url,
                allow_http=self._allow_http,
                protocol=existing.protocol,
                ssrf_policy=self._ssrf_policy,
            )
            if url_res.is_err:
                return Result.fail(url_res.unwrap_err())
            next_url = url_res.unwrap()

        now_res = _require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        updated_res = existing.with_updates(
            name=cmd.name,
            endpoint_url=next_url,
            auth_type=cmd.auth_type,
            secret_ref=cmd.secret_ref,
            mtls_cert_path=cmd.mtls_cert_path,
            status=cmd.status,
            public_config_json=cmd.public_config_json,
            now_utc=now,
        )
        if updated_res.is_err:
            return Result.fail(updated_res.unwrap_err())
        updated = updated_res.unwrap()
        kafka_policy_res = _validate_kafka_create_or_update_policy(
            updated.protocol,
            updated.auth_type,
            updated.public_config_json,
            allow_http=_effective_allow_http(
                allow_http=self._allow_http,
                ssrf_policy=self._ssrf_policy,
            ),
        )
        if kafka_policy_res.is_err:
            return Result.fail(kafka_policy_res.unwrap_err())
        cert_root_res = _validate_cert_root_containment(
            updated.mtls_cert_path, allowed_cert_root=self._allowed_cert_root
        )
        if cert_root_res.is_err:
            return Result.fail(cert_root_res.unwrap_err())
        audit_res = await _append_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.CONNECTION_UPDATE,
            resource_type="connection",
            resource_id=updated.id,
            reason=f"Updated connection '{updated.name}'",
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        saved_res = await self._repo.save_connection(updated)
        if saved_res.is_err:
            return Result.fail(saved_res.unwrap_err())
        saved = saved_res.unwrap()

        if self._oauth2_token_store is not None and (
            saved.secret_ref != existing.secret_ref or saved.auth_type != existing.auth_type
        ):
            evict_res = await self._oauth2_token_store.delete_token(existing.id)
            if evict_res.is_err:
                logger.error(
                    "oauth2_token_cache_eviction_failed",
                    connection_id=existing.id,
                    error_code=evict_res.unwrap_err().code,
                )

        return Result.ok(saved)


class DeleteConnectionUseCase:
    """Delete a connection and tear down any bound Temporal Schedules."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        sync_orchestrator: ConnectionSyncOrchestratorPort | None = None,
        ops_store: OpsStorePort | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._repo = connection_repo
        self._orchestrator = sync_orchestrator
        self._ops_store = ops_store
        self._clock = clock

    async def execute(
        self,
        connection_id: str,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[None, DomainError]:
        if self._repo is None:
            return Result.fail(_store_unavailable())
        existing = await self._repo.get_by_id(connection_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{connection_id}' was not found.",
                    remediation_hint="Verify the connection ID.",
                )
            )
        del_now_res = _require_aware_now(self._clock)
        if del_now_res.is_err:
            return Result.fail(del_now_res.unwrap_err())
        audit_res = await _append_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.CONNECTION_DELETE,
            resource_type="connection",
            resource_id=existing.id,
            reason=f"Deleted connection '{existing.name}' ({existing.slug})",
            now=del_now_res.unwrap(),
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        entities = await self._repo.list_entities(existing.id)
        if self._orchestrator is not None:
            for ent in entities:
                if ent.temporal_schedule_id:
                    sched_res = await self._orchestrator.delete_sync_schedule(
                        schedule_id=ent.temporal_schedule_id
                    )
                    if sched_res.is_err:
                        sched_err = sched_res.unwrap_err()
                        logger.error(
                            "connection_delete_schedule_cleanup_failed",
                            connection_id=existing.id,
                            entity_id=ent.id,
                            schedule_id=ent.temporal_schedule_id,
                            error_code=sched_err.code,
                            error_message=scrub_string_value(sched_err.message),
                        )
                        if not isinstance(sched_err, NotFoundError):
                            return Result.fail(sched_err)
        del_res = await self._repo.delete_connection(existing.id)
        if del_res.is_err:
            return Result.fail(del_res.unwrap_err())
        return Result.ok(None)


def _translate_outbound_error(err: DomainError) -> DomainError:
    """Isolate upstream connector/IdP/secret failures from Integrena API client status codes.

    Prevents upstream 401/403/404/413/422 responses from leaking as Integrena API 401
    (which would forcibly log out dashboard operators) or blaming operator requests.
    """
    if isinstance(err, (InternalError, TransientError, RateLimitedError, UpstreamFailureError)):
        return err
    return UpstreamFailureError(
        code=err.code,
        message=err.message,
        remediation_hint=err.remediation_hint,
    )


async def _run_with_oauth2_retry[T](
    *,
    resolved_auth: ResolvedConnectionAuth,
    oauth2_tokens: OAuth2TokenManagerPort | None,
    operation: Callable[[Mapping[str, str] | None], Awaitable[Result[T, DomainError]]],
) -> Result[T, DomainError]:
    """Execute a discovery/probe HTTP call with single-flight OAuth2 token refresh on expiry."""
    headers = resolved_auth.headers or None
    res = await operation(headers)
    if (
        res.is_err
        and isinstance(res.unwrap_err(), HttpAuthExpiredError)
        and resolved_auth.oauth2_config is not None
        and oauth2_tokens is not None
        and resolved_auth.access_token is not None
    ):
        rot_res = await oauth2_tokens.refresh_if_unchanged(
            resolved_auth.oauth2_config,
            stale_access_token=resolved_auth.access_token,
        )
        if rot_res.is_ok:
            rotated = rot_res.unwrap()
            refreshed_headers = {
                **(headers or {}),
                "Authorization": f"{rotated.token_type} {rotated.access_token}",
            }
            return await operation(refreshed_headers)
        return Result.fail(rot_res.unwrap_err())
    return res


class TestConnectionUseCase:
    """Execute a live probe against a connection's endpoint and persist test status."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        discovery_connector: EntityDiscoveryPort | None,
        secret_provider: SecretProviderPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        allow_http_endpoints: bool = False,
        mtls_dir: Path | None = None,
        mtls_configured: bool = False,
        ssrf_policy: SsrfPolicy | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._repo = connection_repo
        self._discovery = discovery_connector
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._allow_http = allow_http_endpoints
        self._mtls_dir = mtls_dir
        self._mtls_configured = mtls_configured
        self._ssrf_policy = ssrf_policy
        self._clock = clock

    async def _persist_preflight_failure(
        self,
        conn: ConnectionSpec,
        *,
        now: datetime,
        status: ConnectionTestStatus,
    ) -> None:
        if self._repo is None:
            return
        updated = replace(
            conn,
            last_tested_at_utc=now,
            last_test_status=status,
            updated_at_utc=now,
        )
        save_res = await self._repo.save_connection(updated)
        if save_res.is_err:
            logger.error(
                "connection_preflight_status_persist_failed",
                connection_id=conn.id,
                status=status.value,
                error_code=save_res.unwrap_err().code,
            )

    async def execute(self, connection_id: str) -> Result[ConnectionTestResultDto, DomainError]:
        if self._repo is None:
            return Result.fail(_store_unavailable())
        conn = await self._repo.get_by_id(connection_id)
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{connection_id}' was not found.",
                    remediation_hint="Verify the connection ID.",
                )
            )
        now_res = _require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()

        if conn.protocol is ConnectionProtocol.KAFKA:
            effective_allow_http = _effective_allow_http(
                allow_http=self._allow_http,
                ssrf_policy=self._ssrf_policy,
            )
            broker_auth_res = resolve_broker_connection_auth(
                connection_id=conn.id,
                auth_type=conn.auth_type,
                secret_ref=conn.secret_ref,
                secret_provider=self._secrets,
                public_config_json=conn.public_config_json,
                mtls_dir=self._mtls_dir,
                mtls_cert_path=conn.mtls_cert_path,
                allow_plaintext_brokers=effective_allow_http,
            )
            if broker_auth_res.is_err:
                auth_err = broker_auth_res.unwrap_err()
                is_cert_failure = auth_err.code in (
                    "MTLS_BUNDLE_UNAVAILABLE",
                    "INVALID_MTLS_CERT_PATH",
                ) or (
                    conn.auth_type is ConnectionAuthType.MTLS
                    and auth_err.code == "INVALID_BROKER_CONFIG"
                )
                fail_status = (
                    ConnectionTestStatus.CERT_ERROR
                    if is_cert_failure
                    else ConnectionTestStatus.UNREACHABLE
                )
                await self._persist_preflight_failure(conn, now=now, status=fail_status)
                if (
                    isinstance(auth_err, ValidationError)
                    and auth_err.code in _LOCAL_KAFKA_VALIDATION_CODES
                ):
                    return Result.fail(auth_err)
                return Result.fail(_translate_outbound_error(auth_err))
            resolved_broker_auth = broker_auth_res.unwrap()
            if (
                resolved_broker_auth.sasl_mechanism == BrokerSaslMechanism.OAUTHBEARER.value
                and self._oauth2_tokens is None
            ):
                await self._persist_preflight_failure(
                    conn,
                    now=now,
                    status=ConnectionTestStatus.UNREACHABLE,
                )
                return Result.fail(
                    TransientError(
                        code="OAUTH2_TOKEN_MANAGER_UNAVAILABLE",
                        message=(
                            "OAUTHBEARER Kafka authentication requires a configured "
                            "OAuth2 token manager on this runtime."
                        ),
                        remediation_hint=(
                            "Wire OAuth2TokenManagerPort on ApiRuntime before probing "
                            "OAUTHBEARER Kafka connections."
                        ),
                    )
                )
            brokers = [part.strip() for part in conn.endpoint_url.split(",") if part.strip()]
            parsed_brokers: list[tuple[str, int]] = []
            parse_err: DomainError | None = None
            for broker in brokers:
                if ":" not in broker:
                    parse_err = ValidationError(
                        code="INVALID_KAFKA_BOOTSTRAP_SERVERS",
                        message=f"Invalid Kafka broker '{broker}'.",
                        remediation_hint="Use host:port format for Kafka brokers.",
                    )
                    break
                host, port_s = broker.rsplit(":", 1)
                try:
                    port_num = int(port_s)
                except ValueError:
                    port_num = 0
                if port_num < 1 or port_num > 65535:
                    parse_err = ValidationError(
                        code="INVALID_KAFKA_PORT",
                        message=f"Invalid Kafka broker port in '{broker}'.",
                        remediation_hint="Specify a valid TCP port between 1 and 65535.",
                    )
                    break
                parsed_brokers.append((host, port_num))
            if parse_err is not None:
                probe_res: Result[str, DomainError] = Result.fail(parse_err)
            else:
                broker_results = await asyncio.gather(
                    *(
                        _probe_tcp_endpoint(
                            host,
                            port_num,
                            allow_http=effective_allow_http,
                            ssrf_policy=self._ssrf_policy,
                        )
                        for host, port_num in parsed_brokers
                    )
                )
                reachable_msgs: list[str] = []
                last_err: DomainError | None = None
                for b_res in broker_results:
                    if b_res.is_ok:
                        reachable_msgs.append(b_res.unwrap())
                    else:
                        err = b_res.unwrap_err()
                        if err.code == "SSRF_BLOCKED":
                            last_err = err
                            reachable_msgs.clear()
                            break
                        last_err = err
                if reachable_msgs:
                    probe_res = Result.ok(
                        f"Kafka cluster reachable ({len(reachable_msgs)}/{len(brokers)} brokers): "
                        + reachable_msgs[0]
                    )
                else:
                    probe_res = Result.fail(
                        last_err
                        or TransientError(
                            code="TCP_ENDPOINT_UNREACHABLE",
                            message="No Kafka bootstrap brokers are reachable.",
                            remediation_hint="Verify bootstrap server addresses and broker status.",
                        )
                    )
        elif conn.protocol is ConnectionProtocol.SFTP:
            parsed_sftp = urlparse(
                conn.endpoint_url
                if conn.endpoint_url.lower().startswith("sftp://")
                else f"sftp://{conn.endpoint_url}"
            )
            try:
                raw_sftp_port = parsed_sftp.port
            except ValueError:
                raw_sftp_port = 0
            sftp_port = 22 if raw_sftp_port is None else raw_sftp_port
            if sftp_port < 1 or sftp_port > 65535:
                probe_res = Result.fail(
                    ValidationError(
                        code="INVALID_SFTP_PORT",
                        message=f"SFTP endpoint '{conn.endpoint_url}' has an invalid TCP port.",
                        remediation_hint="Specify a valid TCP port between 1 and 65535.",
                    )
                )
            else:
                probe_res = await _probe_tcp_endpoint(
                    parsed_sftp.hostname or "",
                    sftp_port,
                    allow_http=_effective_allow_http(
                        allow_http=self._allow_http,
                        ssrf_policy=self._ssrf_policy,
                    ),
                    ssrf_policy=self._ssrf_policy,
                )
        elif conn.protocol is ConnectionProtocol.WEBHOOK:
            probe_res = Result.ok("Passive inbound webhook gateway configuration verified.")
        else:
            if self._discovery is None:
                return Result.fail(
                    TransientError(
                        code="DISCOVERY_CONNECTOR_UNAVAILABLE",
                        message="Entity discovery HTTP client is not configured on this runtime.",
                        remediation_hint="Wire EntityDiscoveryPort on ApiRuntime.",
                    )
                )
            auth_res = await resolve_connection_auth(
                connection_id=conn.id,
                auth_type=conn.auth_type,
                secret_ref=conn.secret_ref,
                secret_provider=self._secrets,
                oauth2_token_manager=self._oauth2_tokens,
                mtls_configured=self._mtls_configured,
            )
            if auth_res.is_err:
                auth_err = auth_res.unwrap_err()
                fail_status = (
                    ConnectionTestStatus.CERT_ERROR
                    if auth_err.code == "MTLS_BUNDLE_UNAVAILABLE"
                    else ConnectionTestStatus.UNREACHABLE
                )
                await self._persist_preflight_failure(conn, now=now, status=fail_status)
                return Result.fail(_translate_outbound_error(auth_err))
            resolved_auth = auth_res.unwrap()
            discovery = self._discovery
            probe_res = await _run_with_oauth2_retry(
                resolved_auth=resolved_auth,
                oauth2_tokens=self._oauth2_tokens,
                operation=lambda h: discovery.test_connection(conn.endpoint_url, headers=h),
            )
        if probe_res.is_ok:
            status = ConnectionTestStatus.HEALTHY
            detail = probe_res.unwrap()
        else:
            err = probe_res.unwrap_err()
            if isinstance(err, InternalError):
                return Result.fail(err)
            status = ConnectionTestStatus.UNREACHABLE
            detail = f"{err.code}: {scrub_string_value(err.message)}"

        updated = replace(
            conn,
            last_tested_at_utc=now,
            last_test_status=status,
            updated_at_utc=now,
        )
        save_res = await self._repo.save_connection(updated)
        if save_res.is_err:
            return Result.fail(save_res.unwrap_err())
        saved = save_res.unwrap()
        return Result.ok(
            ConnectionTestResultDto(
                connection=saved,
                status=status,
                detail=detail,
                tested_at_utc=now,
            )
        )


class DiscoverConnectionEntitiesUseCase:
    """Discover syncable entities on a utility endpoint and mark already-selected ones."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        discovery_connector: EntityDiscoveryPort | None,
        secret_provider: SecretProviderPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_configured: bool = False,
    ) -> None:
        self._repo = connection_repo
        self._discovery = discovery_connector
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._mtls_configured = mtls_configured

    async def execute(
        self, connection_id: str
    ) -> Result[tuple[DiscoveredEntitySelectionDto, ...], DomainError]:
        if self._repo is None:
            return Result.fail(_store_unavailable())
        conn = await self._repo.get_by_id(connection_id)
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{connection_id}' was not found.",
                    remediation_hint="Verify the connection ID.",
                )
            )
        if conn.protocol in (
            ConnectionProtocol.KAFKA,
            ConnectionProtocol.SFTP,
            ConnectionProtocol.WEBHOOK,
        ):
            return Result.fail(
                ValidationError(
                    code="DISCOVERY_NOT_SUPPORTED",
                    message=(
                        f"Entity discovery is not supported for '{conn.protocol.value}' connections."
                    ),
                    remediation_hint=(
                        "Configure stream topics, SFTP paths, or webhook event routes directly instead."
                    ),
                )
            )
        if self._discovery is None:
            return Result.fail(
                TransientError(
                    code="DISCOVERY_CONNECTOR_UNAVAILABLE",
                    message="Entity discovery HTTP client is not configured on this runtime.",
                    remediation_hint="Wire EntityDiscoveryPort on ApiRuntime.",
                )
            )
        auth_res = await resolve_connection_auth(
            connection_id=conn.id,
            auth_type=conn.auth_type,
            secret_ref=conn.secret_ref,
            secret_provider=self._secrets,
            oauth2_token_manager=self._oauth2_tokens,
            mtls_configured=self._mtls_configured,
        )
        if auth_res.is_err:
            return Result.fail(_translate_outbound_error(auth_res.unwrap_err()))
        resolved_auth = auth_res.unwrap()
        discovery = self._discovery
        disc_res = await _run_with_oauth2_retry(
            resolved_auth=resolved_auth,
            oauth2_tokens=self._oauth2_tokens,
            operation=lambda h: discovery.discover_entities(
                conn.endpoint_url, vendor=conn.vendor, headers=h
            ),
        )
        if disc_res.is_err:
            return Result.fail(_translate_outbound_error(disc_res.unwrap_err()))
        existing = await self._repo.list_entities(conn.id)
        selected_names = {e.source_entity_name.lower() for e in existing}
        return Result.ok(
            tuple(
                DiscoveredEntitySelectionDto(
                    schema=schema,
                    already_selected=schema.name.lower() in selected_names,
                )
                for schema in disc_res.unwrap()
            )
        )


class SaveConnectionEntitiesUseCase:
    """Persist selected entities & reconcile Temporal Schedules for SCHEDULED sync policies."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        sync_orchestrator: ConnectionSyncOrchestratorPort | None = None,
        ops_store: OpsStorePort | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._repo = connection_repo
        self._orchestrator = sync_orchestrator
        self._ops_store = ops_store
        self._clock = clock

    async def execute(
        self,
        cmd: SaveConnectionEntitiesCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[tuple[ConnectionEntityConfig, ...], DomainError]:
        if self._repo is None:
            return Result.fail(_store_unavailable())
        conn = await self._repo.get_by_id(cmd.connection_id)
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{cmd.connection_id}' was not found.",
                    remediation_hint="Verify the connection ID.",
                )
            )
        now_res = _require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        existing_by_name = {
            e.source_entity_name.lower(): e for e in await self._repo.list_entities(conn.id)
        }

        # Phase 1: Validate ALL entity configurations BEFORE mutating DB or Temporal Schedules.
        validated_candidates: list[ConnectionEntityConfig] = []
        for item in cmd.entities:
            resolved_type: CanonicalSyncEntityType | None = None
            if isinstance(item.canonical_entity_type, CanonicalSyncEntityType):
                resolved_type = item.canonical_entity_type
            elif isinstance(item.canonical_entity_type, str) and item.canonical_entity_type.strip():
                candidate_norm = item.canonical_entity_type.strip().upper()
                for member in CanonicalSyncEntityType:
                    if member.value == candidate_norm:
                        resolved_type = member
                        break
            if resolved_type is None:
                return Result.fail(
                    ValidationError(
                        code="UNSUPPORTED_ENTITY",
                        message=(
                            f"Entity '{item.source_entity_name}' does not have a supported "
                            "canonical entity mapping."
                        ),
                        remediation_hint=(
                            "Select only entities mapped to a supported CanonicalSyncEntityType."
                        ),
                    )
                )
            prior = existing_by_name.get(item.source_entity_name.strip().lower())
            if prior is None:
                candidate_res = ConnectionEntityConfig.create(
                    connection_id=conn.id,
                    source_entity_name=item.source_entity_name,
                    canonical_entity_type=resolved_type,
                    is_enabled=item.is_enabled,
                    sync_mode=item.sync_mode,
                    sync_strategy=item.sync_strategy or SyncStrategy.INCREMENTAL,
                    sync_from=item.sync_from or SyncFromWindow.ALL,
                    sync_from_at_utc=item.sync_from_at_utc,
                    schedule_interval=item.schedule_interval,
                    schema_json=item.schema_json,
                    now_utc=now,
                )
            else:
                candidate_res = prior.with_policy(
                    canonical_entity_type=resolved_type,
                    is_enabled=item.is_enabled,
                    sync_mode=item.sync_mode,
                    sync_strategy=item.sync_strategy,
                    sync_from=item.sync_from,
                    sync_from_at_utc=item.sync_from_at_utc,
                    schedule_interval=item.schedule_interval,
                    schema_json=item.schema_json,
                    now_utc=now,
                )
            if candidate_res.is_err:
                return Result.fail(candidate_res.unwrap_err())
            validated_candidates.append(candidate_res.unwrap())

        audit_res = await _append_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.CONNECTION_ENTITY_UPDATE,
            resource_type="connection",
            resource_id=conn.id,
            reason=f"Configured {len(validated_candidates)} sync entity(ies) on '{conn.name}'",
            metadata={"entity_names": ",".join(e.source_entity_name for e in validated_candidates)},
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        # Phase 2: Persist ALL entities in PostgreSQL first so Temporal Schedules never orphan.
        persisted_entities: list[ConnectionEntityConfig] = []
        for candidate in validated_candidates:
            upsert_res = await self._repo.save_entity(candidate)
            if upsert_res.is_err:
                return Result.fail(upsert_res.unwrap_err())
            persisted_entities.append(upsert_res.unwrap())

        # Phase 3: Reconcile Temporal Schedules for persisted entities and record schedule_id.
        reconciled_entities: list[ConnectionEntityConfig] = []
        for persisted in persisted_entities:
            schedule_id = persisted.temporal_schedule_id
            if (
                persisted.is_enabled
                and persisted.sync_mode is SyncMode.SCHEDULED
                and persisted.schedule_interval is not None
            ):
                desired_sched_id = schedule_id or _schedule_id_for(conn.id, persisted.id)
                if self._orchestrator is not None:
                    sched_res = await self._orchestrator.upsert_sync_schedule(
                        schedule_id=desired_sched_id,
                        connection_id=conn.id,
                        connection_entity_id=persisted.id,
                        schedule_interval=persisted.schedule_interval,
                    )
                    if sched_res.is_err:
                        logger.error(
                            "connection_entity_schedule_upsert_failed",
                            connection_id=conn.id,
                            entity_id=persisted.id,
                            schedule_id=desired_sched_id,
                            error_code=sched_res.unwrap_err().code,
                        )
                        return Result.fail(sched_res.unwrap_err())
                if persisted.temporal_schedule_id != desired_sched_id:
                    bound_res = await self._repo.save_entity(
                        replace(persisted, temporal_schedule_id=desired_sched_id)
                    )
                    if bound_res.is_err:
                        return Result.fail(bound_res.unwrap_err())
                    reconciled_entities.append(bound_res.unwrap())
                else:
                    reconciled_entities.append(persisted)
            elif schedule_id is not None:
                if self._orchestrator is not None:
                    del_sched_res = await self._orchestrator.delete_sync_schedule(
                        schedule_id=schedule_id
                    )
                    if del_sched_res.is_err:
                        logger.error(
                            "connection_entity_schedule_delete_failed",
                            connection_id=conn.id,
                            entity_id=persisted.id,
                            schedule_id=schedule_id,
                            error_code=del_sched_res.unwrap_err().code,
                        )
                        return Result.fail(del_sched_res.unwrap_err())
                cleared_res = await self._repo.save_entity(
                    replace(persisted, temporal_schedule_id=None)
                )
                if cleared_res.is_err:
                    return Result.fail(cleared_res.unwrap_err())
                reconciled_entities.append(cleared_res.unwrap())
            else:
                reconciled_entities.append(persisted)

        return Result.ok(tuple(await self._repo.list_entities(conn.id)))


class TriggerEntitySyncUseCase:
    """Queue an on-demand SyncRun and launch ``energy.ConnectionEntitySyncWorkflow`` via Temporal."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        sync_run_repo: SyncRunRepositoryPort | None,
        sync_orchestrator: ConnectionSyncOrchestratorPort | None,
        ops_store: OpsStorePort | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._repo = connection_repo
        self._runs = sync_run_repo
        self._orchestrator = sync_orchestrator
        self._ops_store = ops_store
        self._clock = clock

    async def execute(
        self,
        cmd: TriggerEntitySyncCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[SyncRun, DomainError]:
        if self._repo is None or self._runs is None:
            return Result.fail(_store_unavailable())
        if self._orchestrator is None:
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Master Data Sync orchestrator is not configured on this runtime.",
                    remediation_hint="Wire ConnectionSyncOrchestratorPort on ApiRuntime.",
                )
            )
        conn = await self._repo.get_by_id(cmd.connection_id)
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{cmd.connection_id}' was not found.",
                    remediation_hint="Verify the connection ID.",
                )
            )
        entity = await self._repo.get_entity_by_id(cmd.entity_id)
        if entity is None or entity.connection_id != conn.id:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=f"Entity '{cmd.entity_id}' was not found on connection '{conn.id}'.",
                    remediation_hint="Select a valid configured entity before syncing.",
                )
            )

        now_res = _require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        effective_strategy = cmd.sync_strategy or entity.sync_strategy
        correlation_id = f"sync:{conn.slug}:{generate_id(ConnectionsIdPrefix.SYNC_RUN)}"
        run = SyncRun.queued(
            connection_entity_id=entity.id,
            trigger_type=SyncTriggerType.MANUAL,
            sync_strategy=effective_strategy,
            correlation_id=correlation_id,
            now_utc=now,
        )
        audit_res = await _append_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.CONNECTION_SYNC_TRIGGER,
            resource_type="connection_entity",
            resource_id=entity.id,
            reason=f"Triggered manual sync of '{entity.source_entity_name}' on '{conn.name}'",
            metadata={
                "connection_id": conn.id,
                "sync_run_id": run.id,
                "correlation_id": correlation_id,
            },
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        save_res = await self._runs.save_run(run)
        if save_res.is_err:
            return Result.fail(save_res.unwrap_err())
        saved_run = save_res.unwrap()

        wf_res = await self._orchestrator.trigger_connection_entity_sync(
            connection_id=conn.id,
            connection_entity_id=entity.id,
            trigger_type=SyncTriggerType.MANUAL.value,
            correlation_id=correlation_id,
            sync_run_id=saved_run.id,
            sync_strategy=effective_strategy.value,
        )
        if wf_res.is_err:
            err = wf_res.unwrap_err()
            fail_now_res = _require_aware_now(self._clock)
            fail_now = fail_now_res.unwrap() if fail_now_res.is_ok else now
            failed = saved_run.mark_failed(
                error_detail=f"{err.code}: {err.message}",
                completed_at_utc=fail_now,
            )
            await self._runs.save_run(failed)
            return Result.fail(err)

        updated_run = replace(saved_run, temporal_workflow_id=wf_res.unwrap())
        final_save = await self._runs.save_run(updated_run)
        if final_save.is_err:
            save_err = final_save.unwrap_err()
            logger.error(
                "connection_sync_run_workflow_id_persist_failed",
                connection_id=conn.id,
                entity_id=entity.id,
                sync_run_id=saved_run.id,
                workflow_id=updated_run.temporal_workflow_id,
                error_code=save_err.code,
                error_message=scrub_string_value(save_err.message),
            )
            return Result.fail(save_err)
        return Result.ok(final_save.unwrap())


class ResetEntityCheckpointUseCase:
    """Reset the incremental sync cursor so the next run performs a full resync."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        ops_store: OpsStorePort | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._repo = connection_repo
        self._ops_store = ops_store
        self._clock = clock

    async def execute(
        self,
        cmd: ResetEntityCheckpointCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        if self._repo is None:
            return Result.fail(_store_unavailable())
        entity = await self._repo.get_entity_by_id(cmd.entity_id)
        if entity is None or entity.connection_id != cmd.connection_id:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=(
                        f"Entity '{cmd.entity_id}' was not found on connection "
                        f"'{cmd.connection_id}'."
                    ),
                    remediation_hint="Verify connection_id and entity_id.",
                )
            )
        reason = cmd.reason.strip()
        if not reason:
            return Result.fail(
                ValidationError(
                    code="MISSING_AUDIT_REASON",
                    message="Resetting a sync checkpoint requires an audit reason.",
                    remediation_hint="Provide a plain-English reason for resetting the checkpoint.",
                )
            )
        now_res = _require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        audit_res = await _append_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.CONNECTION_CHECKPOINT_RESET,
            resource_type="connection_entity",
            resource_id=entity.id,
            reason=reason,
            metadata={"connection_id": cmd.connection_id},
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        reset_entity = replace(entity, checkpoint_cursor=None, updated_at_utc=now)
        save_res = await self._repo.save_entity(reset_entity)
        if save_res.is_err:
            return Result.fail(save_res.unwrap_err())
        return Result.ok(save_res.unwrap())


class ListConnectionRunsUseCase:
    """List recent Master Data Sync runs for a connection."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        sync_run_repo: SyncRunRepositoryPort | None,
    ) -> None:
        self._repo = connection_repo
        self._runs = sync_run_repo

    async def execute(
        self, query: ListConnectionRunsQuery
    ) -> Result[tuple[SyncRun, ...], DomainError]:
        if self._repo is None or self._runs is None:
            return Result.fail(_store_unavailable())
        conn = await self._repo.get_by_id(query.connection_id)
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{query.connection_id}' was not found.",
                    remediation_hint="Verify the connection ID.",
                )
            )
        runs = await self._runs.list_runs_by_connection(
            conn.id,
            limit=max(1, min(query.limit, 200)),
            offset=max(0, query.offset),
        )
        return Result.ok(tuple(runs))


class ListEntityRunsUseCase:
    """List sync runs scoped strictly to a single configured entity on a connection."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        sync_run_repo: SyncRunRepositoryPort | None,
    ) -> None:
        self._repo = connection_repo
        self._runs = sync_run_repo

    async def execute(self, query: ListEntityRunsQuery) -> Result[tuple[SyncRun, ...], DomainError]:
        if self._repo is None or self._runs is None:
            return Result.fail(_store_unavailable())
        entity = await self._repo.get_entity_by_id(query.entity_id)
        if entity is None or entity.connection_id != query.connection_id:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=(
                        f"Entity '{query.entity_id}' was not found on connection "
                        f"'{query.connection_id}'."
                    ),
                    remediation_hint="Verify connection_id and entity_id.",
                )
            )
        runs = await self._runs.list_runs_by_entity(
            entity.id,
            limit=max(1, min(query.limit, 200)),
            offset=max(0, query.offset),
        )
        return Result.ok(tuple(runs))


class RemoveConnectionEntityUseCase:
    """Remove a configured entity from a connection while preserving synced canonical data."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        sync_orchestrator: ConnectionSyncOrchestratorPort | None = None,
        ops_store: OpsStorePort | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._repo = connection_repo
        self._orchestrator = sync_orchestrator
        self._ops_store = ops_store
        self._clock = clock

    async def execute(
        self,
        cmd: RemoveConnectionEntityCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[None, DomainError]:
        if self._repo is None:
            return Result.fail(_store_unavailable())
        entity = await self._repo.get_entity_by_id(cmd.entity_id)
        if entity is None or entity.connection_id != cmd.connection_id:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=(
                        f"Entity '{cmd.entity_id}' was not found on connection "
                        f"'{cmd.connection_id}'."
                    ),
                    remediation_hint="Verify connection_id and entity_id.",
                )
            )
        rm_now_res = _require_aware_now(self._clock)
        if rm_now_res.is_err:
            return Result.fail(rm_now_res.unwrap_err())
        audit_res = await _append_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.CONNECTION_ENTITY_REMOVE,
            resource_type="connection_entity",
            resource_id=entity.id,
            reason=f"Removed entity '{entity.source_entity_name}' from connection '{cmd.connection_id}'",
            metadata={
                "connection_id": cmd.connection_id,
                "source_entity_name": entity.source_entity_name,
            },
            now=rm_now_res.unwrap(),
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        if entity.temporal_schedule_id and self._orchestrator is not None:
            sched_res = await self._orchestrator.delete_sync_schedule(
                schedule_id=entity.temporal_schedule_id
            )
            if sched_res.is_err:
                sched_err = sched_res.unwrap_err()
                logger.error(
                    "connection_entity_remove_schedule_cleanup_failed",
                    connection_id=cmd.connection_id,
                    entity_id=entity.id,
                    schedule_id=entity.temporal_schedule_id,
                    error_code=sched_err.code,
                    error_message=scrub_string_value(sched_err.message),
                )
                if not isinstance(sched_err, NotFoundError):
                    return Result.fail(sched_err)

        del_res = await self._repo.delete_entity(entity.id)
        if del_res.is_err:
            return Result.fail(del_res.unwrap_err())
        return Result.ok(None)


class StopEntitySyncUseCase:
    """Cancel active sync runs for an entity and optionally clear its recurring schedule."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        sync_run_repo: SyncRunRepositoryPort | None,
        sync_orchestrator: ConnectionSyncOrchestratorPort | None = None,
        ops_store: OpsStorePort | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._repo = connection_repo
        self._runs = sync_run_repo
        self._orchestrator = sync_orchestrator
        self._ops_store = ops_store
        self._clock = clock

    async def execute(
        self,
        cmd: StopEntitySyncCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[StopEntitySyncResultDto, DomainError]:
        if self._repo is None or self._runs is None:
            return Result.fail(_store_unavailable())
        entity = await self._repo.get_entity_by_id(cmd.entity_id)
        if entity is None or entity.connection_id != cmd.connection_id:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=(
                        f"Entity '{cmd.entity_id}' was not found on connection "
                        f"'{cmd.connection_id}'."
                    ),
                    remediation_hint="Verify connection_id and entity_id.",
                )
            )

        now_res = _require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        active_runs = list(await self._runs.list_active_runs_by_entity(entity.id))
        audit_res = await _append_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.CONNECTION_SYNC_STOP,
            resource_type="connection_entity",
            resource_id=entity.id,
            reason=f"Stopped sync for entity '{entity.source_entity_name}'",
            metadata={
                "connection_id": cmd.connection_id,
                "active_run_count": str(len(active_runs)),
                "scope": cmd.scope.value,
            },
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        canceled_ids: list[str] = []
        for run in active_runs:
            if run.temporal_workflow_id and self._orchestrator is not None:
                cancel_res = await self._orchestrator.cancel_entity_sync(
                    workflow_id=run.temporal_workflow_id
                )
                if cancel_res.is_err:
                    cancel_err = cancel_res.unwrap_err()
                    logger.error(
                        "connection_entity_stop_workflow_cancel_failed",
                        connection_id=cmd.connection_id,
                        entity_id=entity.id,
                        sync_run_id=run.id,
                        workflow_id=run.temporal_workflow_id,
                        error_code=cancel_err.code,
                        error_message=scrub_string_value(cancel_err.message),
                    )
                    if not isinstance(cancel_err, NotFoundError):
                        return Result.fail(cancel_err)
            canceled = run.mark_canceled(
                reason=f"Stopped by operator '{operator.subject}'",
                completed_at_utc=now,
            )
            save_run_res = await self._runs.save_run(canceled)
            if save_run_res.is_err:
                return Result.fail(save_run_res.unwrap_err())
            canceled_ids.append(run.id)

        updated_entity = entity
        schedule_cleared = False
        if cmd.scope is EntityStopScope.RUNS_AND_SCHEDULE and (
            entity.sync_mode is SyncMode.SCHEDULED or entity.temporal_schedule_id is not None
        ):
            if entity.temporal_schedule_id and self._orchestrator is not None:
                sched_res = await self._orchestrator.delete_sync_schedule(
                    schedule_id=entity.temporal_schedule_id
                )
                if sched_res.is_err:
                    sched_err = sched_res.unwrap_err()
                    logger.error(
                        "connection_entity_stop_schedule_delete_failed",
                        connection_id=cmd.connection_id,
                        entity_id=entity.id,
                        schedule_id=entity.temporal_schedule_id,
                        error_code=sched_err.code,
                        error_message=scrub_string_value(sched_err.message),
                    )
                    if not isinstance(sched_err, NotFoundError):
                        return Result.fail(sched_err)
            cleared_entity = replace(
                entity,
                sync_mode=SyncMode.MANUAL,
                schedule_interval=None,
                temporal_schedule_id=None,
                updated_at_utc=now,
            )
            save_entity_res = await self._repo.save_entity(cleared_entity)
            if save_entity_res.is_err:
                return Result.fail(save_entity_res.unwrap_err())
            updated_entity = save_entity_res.unwrap()
            schedule_cleared = True

        return Result.ok(
            StopEntitySyncResultDto(
                entity=updated_entity,
                canceled_run_ids=tuple(canceled_ids),
                schedule_cleared=schedule_cleared,
            )
        )
