"""Shared production runtime composition & graceful shutdown helpers for Energy workers."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import signal
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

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
    MtlsConfig,
    ResilientHttpClient,
    SoapMtlsClient,
    validate_endpoint_url_format,
)
from database import DatabaseProvider
from energy.activities import (
    GemCrosswalkActivities,
    MasterDataSyncActivities,
    MdmExtractActivities,
    MeterAssetSyncActivities,
    ReplayActivities,
    ServiceOrderSyncActivities,
    WorkOrderSyncActivities,
)
from energy.workers.repositories import (
    DatabaseProviderBatchManifestRepository,
    DatabaseProviderConnectionRepository,
    DatabaseProviderDeliveryLedgerRepository,
    DatabaseProviderExtractionJobRepository,
    DatabaseProviderGlobalEntityMapRepository,
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderOutageRepository,
    DatabaseProviderRawEventRepository,
    DatabaseProviderServiceOrderRepository,
    DatabaseProviderSyncRunRepository,
    DatabaseProviderWorkOrderRepository,
)
from secret_store import MountedSecretsProvider
from security import SsrfPolicy

logger = structlog.get_logger(__name__)

DEFAULT_KAFKA_OUTAGE_TOPIC = "energy.outages.realtime"
DEFAULT_KAFKA_CONSUMER_GROUP = "integrena-storm-outage-workers"


@dataclass(frozen=True)
class WorkerCliOptions:
    """Validated CLI & environment bootstrap options for a bulkhead worker process."""

    check_config: bool = False
    vendor: str | None = None
    max_rps: float | None = None
    kafka_outage_topic: str = DEFAULT_KAFKA_OUTAGE_TOPIC
    kafka_consumer_group: str = DEFAULT_KAFKA_CONSUMER_GROUP
    oms_endpoint_url: str | None = None
    enable_escalation_worker: bool = True


def parse_worker_cli_args(
    argv: Sequence[str] | None = None,
    *,
    require_vendor: bool = False,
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
        "--vendor",
        default=env_map.get("INTEGRENA_HES_VENDOR", "").strip() or None,
        help="Target HES vendor slug for dedicated per-HES worker pools (e.g., itron, landis_gyr).",
    )
    parser.add_argument(
        "--max-rps",
        type=float,
        default=None,
        help="Optional per-HES activity rate limit (requests/sec); overrides INTEGRENA_HES_MAX_RPS.",
    )
    parser.add_argument(
        "--oms-endpoint-url",
        default=env_map.get("INTEGRENA_OMS_ENDPOINT_URL", "").strip() or None,
        help="Target utility OMS HTTP endpoint URL for real-time outage alerts.",
    )
    parser.add_argument(
        "--disable-escalation-worker",
        action="store_true",
        help="Disable the concurrent Temporal storm-escalations worker inside storm_worker.",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)

    vendor: str | None = (
        args.vendor.strip().lower()
        if isinstance(args.vendor, str) and args.vendor.strip()
        else None
    )
    if require_vendor and vendor is None:
        raise ValueError(
            "HES vendor is required via --vendor or INTEGRENA_HES_VENDOR environment variable."
        )

    max_rps: float | None = args.max_rps
    if max_rps is None:
        raw_rps = env_map.get("INTEGRENA_HES_MAX_RPS", "").strip()
        if raw_rps:
            max_rps = float(raw_rps)
    if max_rps is not None and max_rps <= 0:
        raise ValueError("max_rps must be > 0 when specified.")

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
        vendor=vendor,
        max_rps=max_rps,
        kafka_outage_topic=kafka_topic,
        kafka_consumer_group=kafka_group,
        oms_endpoint_url=oms_url,
        enable_escalation_worker=not bool(args.disable_escalation_worker),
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

    return {str(k): v for k, v in parsed.items()}


def validate_worker_startup_config(
    settings: CellSettings,
    *,
    environ: Mapping[str, str] | None = None,
) -> None:
    """Validate mTLS bundle, connector manifest, and CellSettings without opening network sockets."""
    env_map = os.environ if environ is None else environ
    raw_mtls = env_map.get("INTEGRENA_MTLS_DIR", "").strip()
    resolve_mtls_config_from_dir(Path(raw_mtls) if raw_mtls else None)
    raw_manifest = env_map.get("INTEGRENA_CONNECTORS_MANIFEST_PATH", "").strip()
    if raw_manifest:
        validate_connector_manifest_file(Path(raw_manifest))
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
) -> tuple[HesConnectorRegistry, MdmEgressRegistry, ErpConnectorRegistry]:
    """Build concrete HES, MDM, and ERP connector registries from a declarative JSON manifest."""
    parsed = validate_connector_manifest_file(manifest_path)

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
    discovery_connector: GenericRestDiscoveryConnector
    delivery_executor: TwoPhaseDeliveryExecutor
    hes_registry: HesConnectorRegistry
    mdm_registry: MdmEgressRegistry
    erp_registry: ErpConnectorRegistry
    mdm_activities: MdmExtractActivities
    gem_activities: GemCrosswalkActivities
    service_order_activities: ServiceOrderSyncActivities
    work_order_activities: WorkOrderSyncActivities
    meter_asset_activities: MeterAssetSyncActivities
    replay_activities: ReplayActivities
    master_data_sync_activities: MasterDataSyncActivities

    async def aclose(self) -> None:
        """Close pooled HTTP and PostgreSQL resources cleanly on shutdown."""
        await self.http_client.aclose()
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
    env_map = os.environ if environ is None else environ
    is_local = settings.env is CellEnvironment.LOCAL

    # Validate static filesystem/manifest configuration BEFORE allocating DB or HTTP pools.
    raw_mtls_dir = env_map.get("INTEGRENA_MTLS_DIR", "").strip()
    mtls_config = resolve_mtls_config_from_dir(Path(raw_mtls_dir) if raw_mtls_dir else None)
    raw_manifest = env_map.get("INTEGRENA_CONNECTORS_MANIFEST_PATH", "").strip()
    manifest_path = Path(raw_manifest) if raw_manifest else None
    if manifest_path is not None:
        validate_connector_manifest_file(manifest_path)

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
    http_client = ResilientHttpClient(
        ssrf_policy=SsrfPolicy(allow_http=is_local, allow_loopback=is_local),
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
    discovery_connector = GenericRestDiscoveryConnector(http_client)
    delivery_executor = TwoPhaseDeliveryExecutor(
        delivery_ledger_repo,
        audit_storage=object_storage,
    )

    loaded_hes = HesConnectorRegistry()
    loaded_mdm = MdmEgressRegistry()
    loaded_erp = ErpConnectorRegistry()
    if manifest_path is not None:
        loaded_hes, loaded_mdm, loaded_erp = load_connector_registries_from_manifest(
            manifest_path,
            http_client=http_client,
            soap_client=soap_client,
            claim_check_router=claim_check_router,
            delivery_executor=delivery_executor,
            gem_repo=gem_repo,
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
    master_data_sync_activities = MasterDataSyncActivities(
        connection_repo=connection_repo,
        sync_run_repo=sync_run_repo,
        discovery_connector=discovery_connector,
        meter_asset_repo=meter_asset_repo,
        service_order_repo=service_order_repo,
        work_order_repo=work_order_repo,
        raw_event_repo=raw_event_repo,
        secret_provider=secret_provider,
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
        discovery_connector=discovery_connector,
        delivery_executor=delivery_executor,
        hes_registry=final_hes,
        mdm_registry=final_mdm,
        erp_registry=final_erp,
        mdm_activities=mdm_activities,
        gem_activities=gem_activities,
        service_order_activities=service_order_activities,
        work_order_activities=work_order_activities,
        meter_asset_activities=meter_asset_activities,
        replay_activities=replay_activities,
        master_data_sync_activities=master_data_sync_activities,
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
