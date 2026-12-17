"""Composition root DI assembly for worker adapters, connector registries, activities, and handlers."""

from __future__ import annotations

import asyncio
import json
import math
import os
import secrets
import socket
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import httpx
import structlog
from sqlalchemy.exc import SQLAlchemyError
from temporalio.client import Client

from audit import DatabaseProviderRawEventRepository
from config import CellEnvironment, CellSettings
from connections import (
    ConnectionStatus,
    DatabaseProviderConnectionRepository,
    DatabaseProviderOAuth2TokenRepository,
    DatabaseProviderSyncRunRepository,
)
from database import DatabaseError, DatabaseProvider
from delivery_ledger import (
    DatabaseProviderDeliveryLedgerRepository,
    DeliveryExecutorPort,
    TwoPhaseDeliveryExecutor,
)
from energy_canonical import ConnectionCategory
from energy_connectors.discovery import GenericRestDiscoveryConnector
from energy_connectors.enterprise import (
    ConnectionBackedOmsPublisher,
    ConnectionRoutedHesCommandAdapter,
    ErpConnectorRegistry,
    ItronEeMdmEgressAdapter,
    KafkaHesDeviceCommandAdapter,
    MdmCommandCallbackAdapter,
    MdmEgressRegistry,
    OracleMdmEgressAdapter,
    RestCisBillingAdapter,
    RestHesDeviceCommandAdapter,
    SapIsuErpConnector,
)
from energy_connectors.hes import (
    HesConnectorRegistry,
    ItronOpenWayHesConnector,
    LandisGyrHesConnector,
    SensusFlexNetHesConnector,
    SiemensEnergyIpHesConnector,
    ZonosHesConnector,
)
from energy_connectors.ports import (
    CommandMessagePublisherPort,
    ErpConnectorPort,
    HesConnectorPort,
    MdmEgressPort,
)
from energy_store import (
    DatabaseProviderBatchManifestRepository,
    DatabaseProviderConsumerRepository,
    DatabaseProviderDeviceCommandRepository,
    DatabaseProviderDisconnectPolicyRepository,
    DatabaseProviderExtractionJobRepository,
    DatabaseProviderGridTopologyRepository,
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderMeterEventRepository,
    DatabaseProviderMeterHesBindingRepository,
    DatabaseProviderPremiseRepository,
    DatabaseProviderServiceOrderRepository,
    DatabaseProviderServicePointRepository,
    DatabaseProviderWorkOrderRepository,
)
from energy_workflows.activities import (
    ConnectionEntitySyncActivities,
    GemCrosswalkActivities,
    MdmExtractActivities,
    MeterAssetSyncActivities,
    OutageBatchActivities,
    OutageEscalationActivities,
    RemoteDisconnectActivities,
    ReplayActivities,
    ServiceOrderSyncActivities,
    WorkOrderSyncActivities,
    build_default_entity_ingestor_registry,
)
from energy_workflows.contracts import HES_COMMAND_RESPONSES_TRIGGER_NAME
from entity_map import DatabaseProviderGlobalEntityMapRepository, GlobalEntityMapRepositoryPort
from http_client import (
    DistributedOAuth2TokenManager,
    HttpClientPort,
    MtlsConfig,
    ResilientHttpClient,
    SoapClientPort,
    SoapMtlsClient,
    validate_endpoint_url_format,
)
from notification import (
    CompileNotificationUseCase,
    DeliverNotificationChannelUseCase,
    Jinja2TemplateRenderer,
    NotificationActivities,
    NotificationRetentionService,
    SqlAlchemyNotificationUnitOfWork,
    TemporalNotificationDispatchTrigger,
    build_default_channel_strategies,
)
from pubsub import (
    KafkaBrokerPlugin,
    KafkaSaslMechanism,
    KafkaSecurityConfig,
    KafkaSecurityProtocol,
    MessagePublisherPort,
    PubSubEnvelope,
)
from secret_store import MountedSecretsProvider
from security import SsrfPolicy, resolve_token_cipher
from security.http_ssrf import build_ssrf_pinned_http_client
from seedwork import DomainError, JsonDict, Result, TransientError
from storage import ClaimCheckPort
from storage.adapters import ObstoreObjectStorage
from storage.claim_check import ClaimCheckRouter
from temporal import TemporalConnectionConfig, TemporalTlsConfig, egress_task_queue
from worker.stream_bridge import StreamCorrelationResolverPort, StreamSignalTarget

logger = structlog.get_logger(__name__)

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
    settings: CellSettings,
    *,
    environ: Mapping[str, str] | None = None,
) -> KafkaSecurityConfig:
    """Build validated Kafka TLS/mTLS + SASL config from environment variables."""
    env_map = os.environ if environ is None else environ
    default_proto = (
        KafkaSecurityProtocol.PLAINTEXT.value
        if settings.env is CellEnvironment.LOCAL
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


class PubSubCommandMessagePublisher(CommandMessagePublisherPort):
    """Composition-root adapter bridging ``CommandMessagePublisherPort`` onto ``platform/pubsub``."""

    def __init__(self, publisher: MessagePublisherPort) -> None:
        self._publisher = publisher
        self._started = False
        self._start_lock = asyncio.Lock()

    async def _ensure_started(self) -> Result[None, DomainError]:
        if self._started:
            return Result.ok(None)
        async with self._start_lock:
            if not self._started:
                try:
                    await self._publisher.start()
                except (OSError, TimeoutError, RuntimeError) as exc:
                    logger.exception(
                        "kafka_command_publisher_start_failed",
                        error=str(exc),
                    )
                    return Result.fail(
                        TransientError(
                            code="KAFKA_PUBLISHER_START_FAILED",
                            message=f"Failed to start Kafka command publisher: {exc}",
                            remediation_hint=(
                                "Verify Kafka broker connectivity, TLS configuration, and credentials."
                            ),
                        )
                    )
                self._started = True
        return Result.ok(None)

    async def publish_json(
        self,
        *,
        topic: str,
        key: str,
        payload_bytes: bytes,
        correlation_id: str | None = None,
        headers: Mapping[str, str] | None = None,
        event_type: str = "energy.device_command",
    ) -> Result[str, DomainError]:
        start_res = await self._ensure_started()
        if start_res.is_err:
            return Result.fail(start_res.unwrap_err())
        filtered_headers: dict[str, str] = {}
        if headers:
            for k, v in headers.items():
                if k.strip().lower() not in _RESERVED_PUBSUB_HEADERS:
                    filtered_headers[k] = v
        env_res = PubSubEnvelope.create(
            event_type=event_type.strip() or "energy.device_command",
            payload_bytes=payload_bytes,
            partition_key=key,
            correlation_id=correlation_id,
            headers=filtered_headers or None,
        )
        if env_res.is_err:
            return Result.fail(env_res.unwrap_err())
        dest_uri = topic if "://" in topic else f"kafka://{topic}"
        pub_res = await self._publisher.publish(dest_uri, env_res.unwrap())
        if pub_res.is_err:
            return Result.fail(pub_res.unwrap_err())
        receipt = pub_res.unwrap()
        return Result.ok(receipt.message_id)

    async def aclose(self) -> None:
        async with self._start_lock:
            if self._started:
                self._started = False
                await self._publisher.close()


class DeviceCommandStreamCorrelationResolver(StreamCorrelationResolverPort):
    """Resolves inbound HES Kafka callback correlation keys to running command batch workflows."""

    def __init__(self, command_repo: DatabaseProviderDeviceCommandRepository) -> None:
        self._command_repo = command_repo

    async def resolve_signal_target(
        self,
        *,
        correlation_key: str,
        payload: JsonDict,
    ) -> Result[StreamSignalTarget | None, DomainError]:
        try:
            cmd = await self._command_repo.get_command_by_id(correlation_key)
            if cmd is None:
                raw_vendor = payload.get("hes_vendor")
                raw_hes_cmd = payload.get("hes_command_id") or correlation_key
                if (
                    isinstance(raw_vendor, str)
                    and raw_vendor.strip()
                    and isinstance(raw_hes_cmd, str)
                    and raw_hes_cmd.strip()
                ):
                    cmd = await self._command_repo.get_command_by_hes_command_id(
                        hes_vendor=raw_vendor.strip(),
                        hes_command_id=raw_hes_cmd.strip(),
                    )
            if cmd is None:
                return Result.ok(None)
            batch = await self._command_repo.get_batch_by_id(cmd.batch_id)
            if batch is None or not batch.temporal_workflow_id:
                return Result.ok(None)
            return Result.ok(
                StreamSignalTarget(
                    workflow_id=batch.temporal_workflow_id,
                    record_id=cmd.id,
                    is_terminal=cmd.is_terminal or batch.is_terminal,
                )
            )
        except (DatabaseError, SQLAlchemyError, TimeoutError, ConnectionError, OSError) as exc:
            logger.exception(
                "stream_bridge_correlation_db_error",
                correlation_key=correlation_key,
                error=str(exc),
            )
            return Result.fail(
                TransientError(
                    code="STREAM_CORRELATION_DB_UNAVAILABLE",
                    message=f"Transient database error during signal correlation lookup: {exc}",
                    remediation_hint="Retry processing the Kafka batch after DB connectivity recovers.",
                )
            )

    async def record_late_signal(
        self,
        *,
        record_id: str,
        payload: JsonDict,
    ) -> Result[None, DomainError]:
        try:
            cmd = await self._command_repo.get_command_by_id(record_id)
            if cmd is None:
                return Result.ok(None)
            updated = cmd.record_late_callback(payload)
            save_res = await self._command_repo.save_commands((updated,))
            if save_res.is_err:
                err = save_res.unwrap_err()
                logger.error(
                    "stream_bridge_late_signal_persist_failed",
                    command_id=record_id,
                    error_code=err.code,
                    error=err.message,
                )
                return Result.fail(err)
            return Result.ok(None)
        except (DatabaseError, SQLAlchemyError, TimeoutError, ConnectionError, OSError) as exc:
            logger.exception(
                "stream_bridge_late_signal_db_error",
                command_id=record_id,
                error=str(exc),
            )
            return Result.fail(
                TransientError(
                    code="STREAM_LATE_SIGNAL_DB_UNAVAILABLE",
                    message=f"Transient database error persisting late callback audit: {exc}",
                    remediation_hint="Retry processing the Kafka batch after DB connectivity recovers.",
                )
            )


def resolve_mtls_config_from_dir(mtls_dir: Path | None) -> MtlsConfig | None:
    """Load mutual-TLS certificate paths from a mounted K8s ESO directory (fail-fast if partial)."""
    if mtls_dir is None or not mtls_dir.is_dir():
        return None
    cert_path = mtls_dir / "client.crt"
    key_path = mtls_dir / "client.key"
    ca_path = mtls_dir / "ca.crt"
    has_cert = cert_path.is_file()
    has_key = key_path.is_file()
    if not has_cert and not has_key:
        return None
    if has_cert != has_key:
        raise ValueError(
            f"Incomplete mTLS bundle in '{mtls_dir}': both client.crt and client.key are required."
        )
    return MtlsConfig(
        client_cert_path=str(cert_path),
        client_key_path=str(key_path),
        ca_bundle_path=str(ca_path) if ca_path.is_file() else None,
    )


_SUPPORTED_HES_URL_KEYS: Mapping[str, str] = {
    "landis_gyr": "base_url",
    "itron": "endpoint_url",
    "zonos": "base_url",
    "siemens": "base_url",
    "sensus": "base_url",
}
_SUPPORTED_MDM_URL_KEYS: Mapping[str, str] = {
    "oracle_mdm": "endpoint_url",
    "itron_ee": "endpoint_url",
}
_SUPPORTED_ERP_URL_KEYS: Mapping[str, str] = {
    "sap_isu": "base_url",
}


def _req_url(section: Mapping[str, object], key: str, *, label: str) -> str:
    val = section.get(key)
    if not isinstance(val, str) or not val.strip():
        raise ValueError(f"Connector manifest '{label}.{key}' must be a non-empty URL string.")
    return validate_endpoint_url_format(val.strip(), field_name=f"{label}.{key}")


def validate_connector_manifest_file(manifest_path: Path) -> dict[str, object]:
    """Validate connector manifest JSON structure, supported systems, and URLs without I/O pools."""
    parsed: object = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(parsed, dict):
        raise ValueError("Connector manifest root must be a JSON object.")

    for section_name, expected_keys, label in (
        ("hes", _SUPPORTED_HES_URL_KEYS, "HES vendor"),
        ("mdm", _SUPPORTED_MDM_URL_KEYS, "MDM system"),
        ("erp", _SUPPORTED_ERP_URL_KEYS, "ERP system"),
    ):
        section = parsed.get(section_name) or {}
        if not isinstance(section, dict):
            raise ValueError(f"Connector manifest '{section_name}' section must be a JSON object.")
        for raw_key, raw_cfg in section.items():
            if not isinstance(raw_cfg, dict):
                raise ValueError(
                    f"Connector manifest '{section_name}.{raw_key}' must be a JSON object."
                )
            norm = str(raw_key).strip().lower()
            url_key = expected_keys.get(norm)
            if url_key is None:
                raise ValueError(f"Unsupported {label} '{norm}' in connector manifest.")
            _req_url(raw_cfg, url_key, label=f"{section_name}.{norm}")
            raw_rps = raw_cfg.get("max_rps")
            if raw_rps is not None and (
                isinstance(raw_rps, bool)
                or not isinstance(raw_rps, int | float)
                or not math.isfinite(float(raw_rps))
                or float(raw_rps) <= 0.0
            ):
                raise ValueError(
                    f"Connector manifest '{section_name}.{norm}.max_rps' must be a finite number > 0."
                )

    return {str(k): v for k, v in parsed.items()}


def _resolve_mtls_dir(
    settings: CellSettings,
    environ: Mapping[str, str] | None,
) -> Path | None:
    if environ is not None:
        raw = environ.get("INTEGRENA_MTLS_DIR", "").strip()
        return Path(raw) if raw else None
    return settings.mtls_dir


def _resolve_manifest_path(
    settings: CellSettings,
    environ: Mapping[str, str] | None,
) -> Path | None:
    if environ is not None:
        raw = environ.get("INTEGRENA_CONNECTORS_MANIFEST_PATH", "").strip()
        return Path(raw) if raw else None
    return settings.connectors_manifest_path


def build_temporal_connection_config(
    settings: CellSettings,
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
    settings: CellSettings,
    *,
    environ: Mapping[str, str] | None = None,
) -> None:
    """Validate mTLS bundle, connector manifest, Temporal TLS, Kafka security, and CellSettings."""
    resolve_mtls_config_from_dir(_resolve_mtls_dir(settings, environ))
    manifest_path = _resolve_manifest_path(settings, environ)
    if manifest_path is not None:
        validate_connector_manifest_file(manifest_path)
    build_temporal_connection_config(settings, environ=environ)
    build_kafka_security_config(settings, environ=environ)
    if not settings.object_store_bucket.strip():
        raise ValueError("CellSettings.object_store_bucket must be non-empty.")


def load_connector_registries_from_manifest(
    manifest_path: Path,
    *,
    http_client: HttpClientPort,
    soap_client: SoapClientPort,
    claim_check_router: ClaimCheckPort,
    delivery_executor: DeliveryExecutorPort,
    gem_repo: GlobalEntityMapRepositoryPort,
    parsed_manifest: Mapping[str, object] | None = None,
) -> tuple[HesConnectorRegistry, MdmEgressRegistry, ErpConnectorRegistry]:
    """Build concrete HES, MDM, and ERP connector registries from a declarative JSON manifest."""
    parsed = (
        dict(parsed_manifest)
        if parsed_manifest is not None
        else validate_connector_manifest_file(manifest_path)
    )

    hes_connectors: list[HesConnectorPort] = []
    hes_section = parsed.get("hes") or {}
    if isinstance(hes_section, dict):
        for vendor_key, raw_cfg in hes_section.items():
            if not isinstance(raw_cfg, dict):
                continue
            v = str(vendor_key).strip().lower()
            if v == "landis_gyr":
                hes_connectors.append(
                    LandisGyrHesConnector(
                        base_url=_req_url(raw_cfg, "base_url", label=f"hes.{v}"),
                        http_client=http_client,
                        delivery_executor=delivery_executor,
                    )
                )
            elif v == "itron":
                hes_connectors.append(
                    ItronOpenWayHesConnector(
                        endpoint_url=_req_url(raw_cfg, "endpoint_url", label=f"hes.{v}"),
                        soap_client=soap_client,
                        delivery_executor=delivery_executor,
                    )
                )
            elif v == "zonos":
                hes_connectors.append(
                    ZonosHesConnector(
                        base_url=_req_url(raw_cfg, "base_url", label=f"hes.{v}"),
                        http_client=http_client,
                        delivery_executor=delivery_executor,
                    )
                )
            elif v == "siemens":
                hes_connectors.append(
                    SiemensEnergyIpHesConnector(
                        base_url=_req_url(raw_cfg, "base_url", label=f"hes.{v}"),
                        http_client=http_client,
                        delivery_executor=delivery_executor,
                    )
                )
            elif v == "sensus":
                hes_connectors.append(
                    SensusFlexNetHesConnector(
                        base_url=_req_url(raw_cfg, "base_url", label=f"hes.{v}"),
                        http_client=http_client,
                        delivery_executor=delivery_executor,
                    )
                )

    mdm_adapters: list[MdmEgressPort] = []
    mdm_section = parsed.get("mdm") or {}
    if isinstance(mdm_section, dict):
        for system_key, raw_cfg in mdm_section.items():
            if not isinstance(raw_cfg, dict):
                continue
            s = str(system_key).strip().lower()
            if s == "oracle_mdm":
                mdm_adapters.append(
                    OracleMdmEgressAdapter(
                        endpoint_url=_req_url(raw_cfg, "endpoint_url", label=f"mdm.{s}"),
                        http_client=http_client,
                        claim_check_router=claim_check_router,
                        delivery_executor=delivery_executor,
                    )
                )
            elif s == "itron_ee":
                mdm_adapters.append(
                    ItronEeMdmEgressAdapter(
                        endpoint_url=_req_url(raw_cfg, "endpoint_url", label=f"mdm.{s}"),
                        soap_client=soap_client,
                        claim_check_router=claim_check_router,
                        delivery_executor=delivery_executor,
                    )
                )

    erp_connectors: list[ErpConnectorPort] = []
    erp_section = parsed.get("erp") or {}
    if isinstance(erp_section, dict):
        for erp_key, raw_cfg in erp_section.items():
            if not isinstance(raw_cfg, dict):
                continue
            e = str(erp_key).strip().lower()
            if e == "sap_isu":
                erp_connectors.append(
                    SapIsuErpConnector(
                        base_url=_req_url(raw_cfg, "base_url", label=f"erp.{e}"),
                        http_client=http_client,
                        delivery_executor=delivery_executor,
                        gem_repo=gem_repo,
                    )
                )

    logger.info(
        "worker_connector_manifest_loaded",
        hes_count=len(hes_connectors),
        mdm_count=len(mdm_adapters),
        erp_count=len(erp_connectors),
    )
    return (
        HesConnectorRegistry(hes_connectors),
        MdmEgressRegistry(mdm_adapters),
        ErpConnectorRegistry(erp_connectors),
    )


@dataclass
class WorkerDependencies:
    """Lifecycle-managed concrete runtime dependencies constructed from CellSettings."""

    settings: CellSettings
    db_provider: DatabaseProvider
    object_storage: ObstoreObjectStorage
    http_client: ResilientHttpClient
    soap_client: SoapMtlsClient
    claim_check_router: ClaimCheckRouter
    consumer_repo: DatabaseProviderConsumerRepository
    premise_repo: DatabaseProviderPremiseRepository
    service_point_repo: DatabaseProviderServicePointRepository
    meter_asset_repo: DatabaseProviderMeterAssetRepository
    meter_hes_binding_repo: DatabaseProviderMeterHesBindingRepository
    grid_topology_repo: DatabaseProviderGridTopologyRepository
    batch_manifest_repo: DatabaseProviderBatchManifestRepository
    meter_event_repo: DatabaseProviderMeterEventRepository
    extraction_job_repo: DatabaseProviderExtractionJobRepository
    gem_repo: DatabaseProviderGlobalEntityMapRepository
    delivery_ledger_repo: DatabaseProviderDeliveryLedgerRepository
    service_order_repo: DatabaseProviderServiceOrderRepository
    work_order_repo: DatabaseProviderWorkOrderRepository
    disconnect_policy_repo: DatabaseProviderDisconnectPolicyRepository
    device_command_repo: DatabaseProviderDeviceCommandRepository
    connection_repo: DatabaseProviderConnectionRepository
    secret_provider: MountedSecretsProvider | None
    sync_run_repo: DatabaseProviderSyncRunRepository
    raw_event_repo: DatabaseProviderRawEventRepository
    oauth2_token_store: DatabaseProviderOAuth2TokenRepository | None
    oauth2_token_manager: DistributedOAuth2TokenManager | None
    discovery_connector: GenericRestDiscoveryConnector
    delivery_executor: TwoPhaseDeliveryExecutor
    hes_registry: HesConnectorRegistry
    mdm_registry: MdmEgressRegistry
    erp_registry: ErpConnectorRegistry
    egress_rate_limits: Mapping[str, float]
    mdm_activities: MdmExtractActivities
    gem_activities: GemCrosswalkActivities
    service_order_activities: ServiceOrderSyncActivities
    work_order_activities: WorkOrderSyncActivities
    meter_asset_activities: MeterAssetSyncActivities
    replay_activities: ReplayActivities
    connection_entity_sync_activities: ConnectionEntitySyncActivities
    remote_disconnect_activities: RemoteDisconnectActivities
    command_message_publisher: PubSubCommandMessagePublisher
    notification_http_client: httpx.AsyncClient
    notification_activities: NotificationActivities
    notification_retention_service: NotificationRetentionService
    mtls_configured: bool = False

    async def discover_egress_slugs(self) -> tuple[str, ...]:
        """Discover validated outbound egress queue slugs from active HES connections."""
        slugs: set[str] = set()
        all_conns = await self.connection_repo.list_connections()
        for conn in all_conns:
            if (
                conn.status is not ConnectionStatus.ACTIVE
                or conn.category.strip().upper() != ConnectionCategory.HES.value
            ):
                continue
            candidate = conn.vendor.strip().lower()
            if not candidate:
                continue
            try:
                egress_task_queue(candidate)
            except ValueError as exc:
                logger.error(
                    "worker_egress_slug_invalid_skipped",
                    connection_id=conn.id,
                    connection_slug=conn.slug,
                    vendor=conn.vendor,
                    error=str(exc),
                )
                continue
            slugs.add(candidate)
        return tuple(sorted(slugs))

    def build_stream_correlation_resolvers(self) -> Mapping[str, StreamCorrelationResolverPort]:
        """Return IoC correlation resolvers keyed by declarative ``@stream_trigger`` trigger_name."""
        return {
            HES_COMMAND_RESPONSES_TRIGGER_NAME: DeviceCommandStreamCorrelationResolver(
                self.device_command_repo
            ),
        }

    def all_activity_handlers(self) -> tuple[object, ...]:
        """Return all constructed activity handler instances for declarative tier collection."""
        return (
            self.mdm_activities,
            self.gem_activities,
            self.service_order_activities,
            self.work_order_activities,
            self.meter_asset_activities,
            self.replay_activities,
            self.connection_entity_sync_activities,
            self.remote_disconnect_activities,
            self.notification_activities,
        )

    def build_critical_activity_handlers(self, *, temporal_client: Client) -> tuple[object, ...]:
        """Assemble critical-lane activity handlers backed by the shared DI container."""
        oms_publisher = ConnectionBackedOmsPublisher(
            connection_repo=self.connection_repo,
            http_client=self.http_client,
            delivery_executor=self.delivery_executor,
            secret_provider=self.secret_provider,
            oauth2_token_manager=self.oauth2_token_manager,
            mtls_configured=self.mtls_configured,
        )

        async def _resolve_client() -> Result[Client, DomainError]:
            return Result.ok(temporal_client)

        notification_trigger = TemporalNotificationDispatchTrigger(client_resolver=_resolve_client)
        escalation_activities = OutageEscalationActivities(
            meter_event_repo=self.meter_event_repo,
            oms_publisher=oms_publisher,
            notification_trigger=notification_trigger,
        )
        outage_batch_activities = OutageBatchActivities(
            meter_asset_repo=self.meter_asset_repo,
            meter_event_repo=self.meter_event_repo,
            oms_publisher=oms_publisher,
            raw_event_repo=self.raw_event_repo,
            object_storage=self.object_storage,
        )
        return (
            *self.all_activity_handlers(),
            escalation_activities,
            outage_batch_activities,
        )

    async def aclose(self) -> None:
        """Close pooled HTTP, Kafka publisher, OAuth2 IdP client, and PostgreSQL resources cleanly."""
        try:
            await self.command_message_publisher.aclose()
        finally:
            try:
                if self.oauth2_token_manager is not None:
                    await self.oauth2_token_manager.aclose()
            finally:
                try:
                    await self.notification_http_client.aclose()
                finally:
                    try:
                        await self.http_client.aclose()
                    finally:
                        await self.db_provider.close()


def build_worker_dependencies(
    settings: CellSettings,
    *,
    environ: Mapping[str, str] | None = None,
    hes_registry: HesConnectorRegistry | None = None,
    mdm_registry: MdmEgressRegistry | None = None,
    erp_registry: ErpConnectorRegistry | None = None,
) -> WorkerDependencies:
    """Assemble production worker adapters strictly from typed CellSettings & optional manifests."""
    is_local = settings.env is CellEnvironment.LOCAL

    mtls_config = resolve_mtls_config_from_dir(_resolve_mtls_dir(settings, environ))
    manifest_path = _resolve_manifest_path(settings, environ)
    parsed_manifest: dict[str, object] | None = (
        validate_connector_manifest_file(manifest_path) if manifest_path is not None else None
    )

    db_provider = DatabaseProvider.from_url(settings.database_url)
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
        ssrf_policy = SsrfPolicy(allow_http=is_local, allow_loopback=is_local)
        http_client = ResilientHttpClient(
            ssrf_policy=ssrf_policy,
            mtls_config=mtls_config,
        )
        soap_client = SoapMtlsClient(http_client=http_client)
        claim_check_router = ClaimCheckRouter(object_storage)

        consumer_repo = DatabaseProviderConsumerRepository(db_provider)
        premise_repo = DatabaseProviderPremiseRepository(db_provider)
        service_point_repo = DatabaseProviderServicePointRepository(db_provider)
        meter_asset_repo = DatabaseProviderMeterAssetRepository(db_provider)
        meter_hes_binding_repo = DatabaseProviderMeterHesBindingRepository(db_provider)
        grid_topology_repo = DatabaseProviderGridTopologyRepository(db_provider)
        batch_manifest_repo = DatabaseProviderBatchManifestRepository(db_provider)
        meter_event_repo = DatabaseProviderMeterEventRepository(db_provider)
        extraction_job_repo = DatabaseProviderExtractionJobRepository(db_provider)
        gem_repo = DatabaseProviderGlobalEntityMapRepository(db_provider)
        delivery_ledger_repo = DatabaseProviderDeliveryLedgerRepository(db_provider)
        service_order_repo = DatabaseProviderServiceOrderRepository(db_provider)
        work_order_repo = DatabaseProviderWorkOrderRepository(db_provider)
        disconnect_policy_repo = DatabaseProviderDisconnectPolicyRepository(db_provider)
        device_command_repo = DatabaseProviderDeviceCommandRepository(db_provider)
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
        oauth2_token_manager: DistributedOAuth2TokenManager | None = None
        if token_cipher is not None:
            oauth2_token_store = DatabaseProviderOAuth2TokenRepository(
                db_provider, cipher=token_cipher
            )
            oauth2_token_manager = DistributedOAuth2TokenManager.create(
                token_store=oauth2_token_store,
                ssrf_policy=ssrf_policy,
            )
        discovery_connector = GenericRestDiscoveryConnector(http_client)
        delivery_executor = TwoPhaseDeliveryExecutor(
            delivery_ledger_repo,
            audit_storage=object_storage,
        )

        loaded_hes = HesConnectorRegistry()
        loaded_mdm = MdmEgressRegistry()
        loaded_erp = ErpConnectorRegistry()
        egress_rate_limits: dict[str, float] = {}
        if manifest_path is not None and parsed_manifest is not None:
            for section_name in ("hes", "mdm", "erp"):
                section = parsed_manifest.get(section_name) or {}
                if isinstance(section, dict):
                    for raw_slug, raw_cfg in section.items():
                        if isinstance(raw_cfg, dict) and raw_cfg.get("max_rps") is not None:
                            egress_rate_limits[str(raw_slug).strip().lower()] = float(
                                raw_cfg["max_rps"]
                            )
            loaded_hes, loaded_mdm, loaded_erp = load_connector_registries_from_manifest(
                manifest_path,
                http_client=http_client,
                soap_client=soap_client,
                claim_check_router=claim_check_router,
                delivery_executor=delivery_executor,
                gem_repo=gem_repo,
                parsed_manifest=parsed_manifest,
            )

        final_hes = hes_registry if hes_registry is not None else loaded_hes
        final_mdm = mdm_registry if mdm_registry is not None else loaded_mdm
        final_erp = erp_registry if erp_registry is not None else loaded_erp

        mdm_activities = MdmExtractActivities(
            hes_binding_repo=meter_hes_binding_repo,
            extraction_job_repo=extraction_job_repo,
            hes_registry=final_hes,
            object_storage=object_storage,
            mdm_registry=final_mdm,
        )
        gem_activities = GemCrosswalkActivities(gem_repo=gem_repo)
        service_order_activities = ServiceOrderSyncActivities(
            service_order_repo=service_order_repo,
            erp_registry=final_erp,
        )
        work_order_activities = WorkOrderSyncActivities(
            work_order_repo=work_order_repo,
            erp_registry=final_erp,
        )
        meter_asset_activities = MeterAssetSyncActivities(
            meter_asset_repo=meter_asset_repo,
            erp_registry=final_erp,
            hes_binding_repo=meter_hes_binding_repo,
        )
        replay_activities = ReplayActivities(
            extraction_job_repo=extraction_job_repo,
            object_storage=object_storage,
            batch_manifest_repo=batch_manifest_repo,
            meter_asset_repo=meter_asset_repo,
            hes_binding_repo=meter_hes_binding_repo,
            delivery_ledger_repo=delivery_ledger_repo,
            service_order_repo=service_order_repo,
            work_order_repo=work_order_repo,
            hes_registry=final_hes,
            mdm_registry=final_mdm,
            erp_registry=final_erp,
        )
        entity_ingestor_registry = build_default_entity_ingestor_registry(
            consumer_repo=consumer_repo,
            premise_repo=premise_repo,
            service_point_repo=service_point_repo,
            meter_asset_repo=meter_asset_repo,
            hes_binding_repo=meter_hes_binding_repo,
            grid_topology_repo=grid_topology_repo,
            service_order_repo=service_order_repo,
            work_order_repo=work_order_repo,
        )
        connection_entity_sync_activities = ConnectionEntitySyncActivities(
            connection_repo=connection_repo,
            sync_run_repo=sync_run_repo,
            discovery_connector=discovery_connector,
            ingestor_registry=entity_ingestor_registry,
            raw_event_repo=raw_event_repo,
            object_storage=object_storage,
            secret_provider=secret_provider,
            oauth2_token_manager=oauth2_token_manager,
            mtls_configured=mtls_config is not None,
        )
        kafka_plugin = KafkaBrokerPlugin(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            security=build_kafka_security_config(settings, environ=environ),
            client_id=_unique_client_id(f"{settings.utility_id}-worker-cmd-publisher"),
        )
        command_message_publisher = PubSubCommandMessagePublisher(kafka_plugin.build_publisher())
        rest_hes_command_adapter = RestHesDeviceCommandAdapter(
            http_client=http_client,
            delivery_executor=delivery_executor,
            secret_provider=secret_provider,
            oauth2_token_manager=oauth2_token_manager,
            mtls_configured=mtls_config is not None,
        )
        kafka_hes_command_adapter = KafkaHesDeviceCommandAdapter(
            publisher=command_message_publisher,
            delivery_executor=delivery_executor,
        )
        hes_command_adapter = ConnectionRoutedHesCommandAdapter(
            connection_repo=connection_repo,
            rest_adapter=rest_hes_command_adapter,
            kafka_adapter=kafka_hes_command_adapter,
        )
        cis_billing_adapter = RestCisBillingAdapter(
            connection_repo=connection_repo,
            http_client=http_client,
            secret_provider=secret_provider,
            oauth2_token_manager=oauth2_token_manager,
            mtls_configured=mtls_config is not None,
        )
        mdm_callback_adapter = MdmCommandCallbackAdapter(
            connection_repo=connection_repo,
            http_client=http_client,
            kafka_publisher=command_message_publisher,
            delivery_executor=delivery_executor,
            secret_provider=secret_provider,
            oauth2_token_manager=oauth2_token_manager,
            mtls_configured=mtls_config is not None,
        )
        remote_disconnect_activities = RemoteDisconnectActivities(
            policy_repo=disconnect_policy_repo,
            command_repo=device_command_repo,
            raw_event_repo=raw_event_repo,
            object_storage=object_storage,
            meter_asset_repo=meter_asset_repo,
            meter_hes_binding_repo=meter_hes_binding_repo,
            service_point_repo=service_point_repo,
            consumer_repo=consumer_repo,
            meter_event_repo=meter_event_repo,
            hes_command_port=hes_command_adapter,
            cis_billing_port=cis_billing_adapter,
            mdm_callback_port=mdm_callback_adapter,
        )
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
        db_provider.engine.sync_engine.dispose()
        raise

    return WorkerDependencies(
        settings=settings,
        db_provider=db_provider,
        object_storage=object_storage,
        http_client=http_client,
        soap_client=soap_client,
        claim_check_router=claim_check_router,
        consumer_repo=consumer_repo,
        premise_repo=premise_repo,
        service_point_repo=service_point_repo,
        meter_asset_repo=meter_asset_repo,
        meter_hes_binding_repo=meter_hes_binding_repo,
        grid_topology_repo=grid_topology_repo,
        batch_manifest_repo=batch_manifest_repo,
        meter_event_repo=meter_event_repo,
        extraction_job_repo=extraction_job_repo,
        gem_repo=gem_repo,
        delivery_ledger_repo=delivery_ledger_repo,
        service_order_repo=service_order_repo,
        work_order_repo=work_order_repo,
        disconnect_policy_repo=disconnect_policy_repo,
        device_command_repo=device_command_repo,
        connection_repo=connection_repo,
        secret_provider=secret_provider,
        sync_run_repo=sync_run_repo,
        raw_event_repo=raw_event_repo,
        oauth2_token_store=oauth2_token_store,
        oauth2_token_manager=oauth2_token_manager,
        discovery_connector=discovery_connector,
        delivery_executor=delivery_executor,
        hes_registry=final_hes,
        mdm_registry=final_mdm,
        erp_registry=final_erp,
        egress_rate_limits=egress_rate_limits,
        mdm_activities=mdm_activities,
        gem_activities=gem_activities,
        service_order_activities=service_order_activities,
        work_order_activities=work_order_activities,
        meter_asset_activities=meter_asset_activities,
        replay_activities=replay_activities,
        connection_entity_sync_activities=connection_entity_sync_activities,
        remote_disconnect_activities=remote_disconnect_activities,
        command_message_publisher=command_message_publisher,
        notification_http_client=notification_http_client,
        notification_activities=notification_activities,
        notification_retention_service=notification_retention_service,
        mtls_configured=mtls_config is not None,
    )
