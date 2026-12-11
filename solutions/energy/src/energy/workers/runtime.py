"""Shared production runtime composition & graceful shutdown helpers for Energy workers."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import math
import os
import signal
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

import httpx
import structlog

from canonical import GlobalEntityMapRepositoryPort
from config import CellEnvironment, CellSettings
from connectors.discovery import GenericRestDiscoveryConnector
from connectors.enterprise import (
    ErpConnectorRegistry,
    ItronEeMdmEgressAdapter,
    MdmEgressRegistry,
    OracleMdmEgressAdapter,
    SapIsuErpConnector,
)
from connectors.hes import (
    HesConnectorRegistry,
    ItronOpenWayHesConnector,
    LandisGyrHesConnector,
    SensusFlexNetHesConnector,
    SiemensEnergyIpHesConnector,
    ZonosHesConnector,
)
from connectors.ledger import TwoPhaseDeliveryExecutor
from connectors.ports import (
    ClaimCheckPort,
    DeliveryExecutorPort,
    ErpConnectorPort,
    HesConnectorPort,
    HttpClientPort,
    MdmEgressPort,
    SoapClientPort,
)
from connectors.storage import ObstoreObjectStorage
from connectors.transports import (
    ClaimCheckRouter,
    DistributedOAuth2TokenManager,
    MtlsConfig,
    ResilientHttpClient,
    SoapMtlsClient,
    validate_endpoint_url_format,
)
from database import DatabaseProvider
from energy.activities import (
    ConnectionEntitySyncActivities,
    GemCrosswalkActivities,
    MdmExtractActivities,
    MeterAssetSyncActivities,
    ReplayActivities,
    ServiceOrderSyncActivities,
    WorkOrderSyncActivities,
    build_default_entity_ingestor_registry,
)
from energy.workers.repositories import (
    DatabaseProviderBatchManifestRepository,
    DatabaseProviderConnectionRepository,
    DatabaseProviderDeliveryLedgerRepository,
    DatabaseProviderExtractionJobRepository,
    DatabaseProviderGlobalEntityMapRepository,
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderOAuth2TokenRepository,
    DatabaseProviderOutageRepository,
    DatabaseProviderRawEventRepository,
    DatabaseProviderServiceOrderRepository,
    DatabaseProviderSyncRunRepository,
    DatabaseProviderWorkOrderRepository,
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
from secret_store import MountedSecretsProvider
from security import SsrfPolicy, resolve_token_cipher
from security.http_ssrf import build_ssrf_pinned_http_client
from temporal import (
    TemporalConnectionConfig,
    TemporalTlsConfig,
    egress_task_queue,
)

logger = structlog.get_logger(__name__)

DEFAULT_KAFKA_OUTAGE_TOPIC = "energy.outages.realtime"
DEFAULT_KAFKA_CONSUMER_GROUP = "integrena-storm-outage-workers"
DEFAULT_LOCAL_OMS_ENDPOINT = "http://localhost:9100/enterprise/oms/v1/outages"


class WorkerTierOption(StrEnum):
    """Supported execution tiers for the unified Energy Temporal worker CLI."""

    ALL = "all"
    CRITICAL = "critical"
    DEFAULT = "default"
    BATCH = "batch"


@dataclass(frozen=True)
class WorkerCliOptions:
    """Validated CLI & environment bootstrap options for a Temporal/stream worker process."""

    check_config: bool = False
    tier: WorkerTierOption = WorkerTierOption.DEFAULT
    egress_slug: str | None = None
    max_rps: float | None = None
    kafka_outage_topic: str = DEFAULT_KAFKA_OUTAGE_TOPIC
    kafka_consumer_group: str = DEFAULT_KAFKA_CONSUMER_GROUP
    oms_endpoint_url: str | None = None
    enable_critical_worker: bool = True


def parse_worker_cli_args(
    argv: Sequence[str] | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> WorkerCliOptions:
    """Parse worker CLI flags merged cleanly with environment defaults."""
    env_map = os.environ if environ is None else environ
    parser = argparse.ArgumentParser(add_help=True)
    parser.add_argument(
        "--check-config",
        action="store_true",
        help="Validate CellSettings and exit 0 without opening external broker/Temporal sockets.",
    )
    parser.add_argument(
        "--tier",
        choices=[t.value for t in WorkerTierOption],
        default=None,
        help=(
            "Workload execution tier to serve (all, critical, default, batch); "
            "overrides INTEGRENA_WORKER_TIER."
        ),
    )
    parser.add_argument(
        "--egress",
        default=None,
        help=(
            "Run as a dedicated rate-limited egress worker for a connection slug "
            "(e.g., itron, landis_gyr); overrides INTEGRENA_EGRESS_SLUG."
        ),
    )
    parser.add_argument(
        "--max-rps",
        type=float,
        default=None,
        help="Optional egress activity rate limit (requests/sec); overrides INTEGRENA_EGRESS_MAX_RPS.",
    )
    parser.add_argument(
        "--oms-endpoint-url",
        default=env_map.get("INTEGRENA_OMS_ENDPOINT_URL", "").strip() or None,
        help="Target utility OMS HTTP endpoint URL for real-time outage alerts and escalations.",
    )
    parser.add_argument(
        "--disable-critical-worker",
        action="store_true",
        help="Disable the concurrent Temporal critical-tier worker inside storm_worker.",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)

    explicit_tier = args.tier is not None
    explicit_egress = args.egress is not None
    if explicit_tier and explicit_egress:
        raise ValueError("Cannot specify both --tier and --egress on the same worker process.")

    egress_slug: str | None = None
    tier: WorkerTierOption = WorkerTierOption.DEFAULT

    if explicit_tier:
        tier = WorkerTierOption(str(args.tier).strip().lower())
    elif explicit_egress:
        raw_egress = str(args.egress).strip().lower()
        egress_task_queue(raw_egress)
        egress_slug = raw_egress
    else:
        raw_env_tier = env_map.get("INTEGRENA_WORKER_TIER", "").strip().lower()
        raw_env_egress = env_map.get("INTEGRENA_EGRESS_SLUG", "").strip().lower()
        if raw_env_tier and raw_env_egress:
            raise ValueError(
                "Cannot set both INTEGRENA_WORKER_TIER and INTEGRENA_EGRESS_SLUG in the "
                "environment; pass --tier or --egress explicitly or unset one."
            )
        if raw_env_egress:
            egress_task_queue(raw_env_egress)
            egress_slug = raw_env_egress
        elif raw_env_tier:
            tier = WorkerTierOption(raw_env_tier)

    max_rps: float | None = args.max_rps
    if max_rps is None:
        raw_rps = env_map.get("INTEGRENA_EGRESS_MAX_RPS", "").strip()
        if raw_rps:
            max_rps = float(raw_rps)
    if max_rps is not None and (not math.isfinite(max_rps) or max_rps <= 0):
        raise ValueError("max_rps must be a finite number > 0 when specified.")

    kafka_topic = (
        env_map.get("INTEGRENA_KAFKA_OUTAGE_TOPIC", DEFAULT_KAFKA_OUTAGE_TOPIC).strip()
        or DEFAULT_KAFKA_OUTAGE_TOPIC
    )
    kafka_group = (
        env_map.get("INTEGRENA_KAFKA_CONSUMER_GROUP", DEFAULT_KAFKA_CONSUMER_GROUP).strip()
        or DEFAULT_KAFKA_CONSUMER_GROUP
    )
    oms_url = (
        args.oms_endpoint_url.strip()
        if isinstance(args.oms_endpoint_url, str) and args.oms_endpoint_url.strip()
        else None
    )

    return WorkerCliOptions(
        check_config=bool(args.check_config),
        tier=tier,
        egress_slug=egress_slug,
        max_rps=max_rps,
        kafka_outage_topic=kafka_topic,
        kafka_consumer_group=kafka_group,
        oms_endpoint_url=oms_url,
        enable_critical_worker=not bool(args.disable_critical_worker),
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
    """Validate mTLS bundle, connector manifest, Temporal TLS, and CellSettings without sockets."""
    resolve_mtls_config_from_dir(_resolve_mtls_dir(settings, environ))
    manifest_path = _resolve_manifest_path(settings, environ)
    if manifest_path is not None:
        validate_connector_manifest_file(manifest_path)
    build_temporal_connection_config(settings, environ=environ)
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
    meter_asset_repo: DatabaseProviderMeterAssetRepository
    batch_manifest_repo: DatabaseProviderBatchManifestRepository
    outage_repo: DatabaseProviderOutageRepository
    extraction_job_repo: DatabaseProviderExtractionJobRepository
    gem_repo: DatabaseProviderGlobalEntityMapRepository
    delivery_ledger_repo: DatabaseProviderDeliveryLedgerRepository
    service_order_repo: DatabaseProviderServiceOrderRepository
    work_order_repo: DatabaseProviderWorkOrderRepository
    connection_repo: DatabaseProviderConnectionRepository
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
    notification_http_client: httpx.AsyncClient
    notification_activities: NotificationActivities
    notification_retention_service: NotificationRetentionService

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
            self.notification_activities,
        )

    async def aclose(self) -> None:
        """Close pooled HTTP, OAuth2 IdP client, and PostgreSQL resources cleanly on shutdown."""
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

    # Validate static filesystem/manifest configuration ONCE BEFORE allocating DB or HTTP pools.
    mtls_config = resolve_mtls_config_from_dir(_resolve_mtls_dir(settings, environ))
    manifest_path = _resolve_manifest_path(settings, environ)
    parsed_manifest: dict[str, object] | None = (
        validate_connector_manifest_file(manifest_path) if manifest_path is not None else None
    )

    db_provider = DatabaseProvider.from_url(settings.database_url)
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

    meter_asset_repo = DatabaseProviderMeterAssetRepository(db_provider)
    batch_manifest_repo = DatabaseProviderBatchManifestRepository(db_provider)
    outage_repo = DatabaseProviderOutageRepository(db_provider)
    extraction_job_repo = DatabaseProviderExtractionJobRepository(db_provider)
    gem_repo = DatabaseProviderGlobalEntityMapRepository(db_provider)
    delivery_ledger_repo = DatabaseProviderDeliveryLedgerRepository(db_provider)
    service_order_repo = DatabaseProviderServiceOrderRepository(db_provider)
    work_order_repo = DatabaseProviderWorkOrderRepository(db_provider)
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
        oauth2_token_store = DatabaseProviderOAuth2TokenRepository(db_provider, cipher=token_cipher)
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
        hes_section = parsed_manifest.get("hes") or {}
        if isinstance(hes_section, dict):
            for raw_slug, raw_cfg in hes_section.items():
                if isinstance(raw_cfg, dict) and raw_cfg.get("max_rps") is not None:
                    egress_rate_limits[str(raw_slug).strip().lower()] = float(raw_cfg["max_rps"])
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
        meter_asset_repo=meter_asset_repo,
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
    )
    replay_activities = ReplayActivities(
        extraction_job_repo=extraction_job_repo,
        object_storage=object_storage,
        batch_manifest_repo=batch_manifest_repo,
        meter_asset_repo=meter_asset_repo,
        delivery_ledger_repo=delivery_ledger_repo,
        service_order_repo=service_order_repo,
        work_order_repo=work_order_repo,
        hes_registry=final_hes,
        mdm_registry=final_mdm,
        erp_registry=final_erp,
    )
    entity_ingestor_registry = build_default_entity_ingestor_registry(
        meter_asset_repo=meter_asset_repo,
        service_order_repo=service_order_repo,
        work_order_repo=work_order_repo,
    )
    connection_entity_sync_activities = ConnectionEntitySyncActivities(
        connection_repo=connection_repo,
        sync_run_repo=sync_run_repo,
        discovery_connector=discovery_connector,
        ingestor_registry=entity_ingestor_registry,
        raw_event_repo=raw_event_repo,
        secret_provider=secret_provider,
        oauth2_token_manager=oauth2_token_manager,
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

    return WorkerDependencies(
        settings=settings,
        db_provider=db_provider,
        object_storage=object_storage,
        http_client=http_client,
        soap_client=soap_client,
        claim_check_router=claim_check_router,
        meter_asset_repo=meter_asset_repo,
        batch_manifest_repo=batch_manifest_repo,
        outage_repo=outage_repo,
        extraction_job_repo=extraction_job_repo,
        gem_repo=gem_repo,
        delivery_ledger_repo=delivery_ledger_repo,
        service_order_repo=service_order_repo,
        work_order_repo=work_order_repo,
        connection_repo=connection_repo,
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
        notification_http_client=notification_http_client,
        notification_activities=notification_activities,
        notification_retention_service=notification_retention_service,
    )


async def run_until_shutdown(
    runner: Callable[[asyncio.Event], Awaitable[None]],
    *,
    role_name: str,
    settings: CellSettings,
) -> None:
    """Run an async worker loop until SIGTERM/SIGINT, logging structured lifecycle events."""
    shutdown_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _request_shutdown(sig_name: str) -> None:
        logger.info(
            "worker_shutdown_signal_received",
            role=role_name,
            utility_id=settings.utility_id,
            env=settings.env.value,
            signal=sig_name,
        )
        shutdown_event.set()

    installed_signals: list[signal.Signals] = []
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, _request_shutdown, sig.name)
            installed_signals.append(sig)

    logger.info(
        "worker_starting",
        role=role_name,
        utility_id=settings.utility_id,
        env=settings.env.value,
        temporal_address=settings.temporal_address,
    )
    try:
        await runner(shutdown_event)
    finally:
        for sig in installed_signals:
            with contextlib.suppress(NotImplementedError):
                loop.remove_signal_handler(sig)
        logger.info(
            "worker_stopped",
            role=role_name,
            utility_id=settings.utility_id,
            env=settings.env.value,
        )
