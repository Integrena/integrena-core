"""Worker-container-only Energy module specification and HES stream correlation resolver."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType

import structlog
from temporalio.client import Client

from config import RuntimeSettings
from connections import ConnectionRepositoryPort, ConnectionStatus, GenericRestDiscoveryConnector
from energy.entities.models import ConnectionCategory
from energy.entities.repositories import (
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
from energy.manifest import ENERGY_MODULE_NAME
from energy.normalizers.ingestors import build_default_entity_ingestor_registry
from energy.workflows import definitions as energy_workflow_definitions
from energy.workflows.activities import (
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
)
from energy.workflows.contracts import HES_COMMAND_RESPONSES_TRIGGER_NAME
from energy.workflows.correlation import (
    DeviceCommandCorrelationLookupPort,
    DeviceCommandStreamCorrelationResolver,
)
from energy.workflows.gateways.enterprise import (
    ConnectionBackedOmsPublisher,
    ConnectionRoutedHesCommandAdapter,
    ErpConnectorRegistry,
    KafkaHesDeviceCommandAdapter,
    MdmCommandCallbackAdapter,
    MdmEgressRegistry,
    RestCisBillingAdapter,
    RestHesDeviceCommandAdapter,
)
from energy.workflows.gateways.hes import HesConnectorRegistry
from energy.workflows.manifest_loader import (
    extract_energy_egress_rate_limits,
    load_energy_connector_registries_from_manifest,
    validate_energy_connector_manifest_file,
)
from notification import TemporalNotificationDispatchTrigger
from runtime.worker import RuntimeContext, WorkerModuleBundle, WorkerModuleSpec
from seedwork import DomainError, Result
from temporal import StreamCorrelationResolverPort, egress_task_queue

logger = structlog.get_logger(__name__)


def _resolve_manifest_path(
    settings: RuntimeSettings,
    environ: Mapping[str, str] | None,
) -> Path | None:
    if environ is not None:
        raw = environ.get("INTEGRENA_CONNECTORS_MANIFEST_PATH", "").strip()
        return Path(raw) if raw else None
    return settings.connectors_manifest_path


def validate_energy_startup_config(
    settings: RuntimeSettings,
    environ: Mapping[str, str] | None = None,
) -> None:
    """Validate optional legacy Energy connector manifest file at worker startup."""
    manifest_path = _resolve_manifest_path(settings, environ)
    if manifest_path is not None:
        validate_energy_connector_manifest_file(manifest_path)


def build_energy_worker_bundle(
    context: RuntimeContext,
    *,
    hes_registry: HesConnectorRegistry | None = None,
    mdm_registry: MdmEgressRegistry | None = None,
    erp_registry: ErpConnectorRegistry | None = None,
) -> WorkerModuleBundle:
    """Assemble Energy Temporal activities, egress queues, and stream correlation resolvers."""
    db = context.db_provider
    consumer_repo = DatabaseProviderConsumerRepository(db)
    premise_repo = DatabaseProviderPremiseRepository(db)
    service_point_repo = DatabaseProviderServicePointRepository(db)
    meter_asset_repo = DatabaseProviderMeterAssetRepository(db)
    meter_hes_binding_repo = DatabaseProviderMeterHesBindingRepository(db)
    grid_topology_repo = DatabaseProviderGridTopologyRepository(db)
    batch_manifest_repo = DatabaseProviderBatchManifestRepository(db)
    meter_event_repo = DatabaseProviderMeterEventRepository(db)
    extraction_job_repo = DatabaseProviderExtractionJobRepository(db)
    service_order_repo = DatabaseProviderServiceOrderRepository(db)
    work_order_repo = DatabaseProviderWorkOrderRepository(db)
    disconnect_policy_repo = DatabaseProviderDisconnectPolicyRepository(db)
    device_command_repo = DatabaseProviderDeviceCommandRepository(db)

    manifest_path = _resolve_manifest_path(context.settings, context.environ)
    loaded_hes = HesConnectorRegistry()
    loaded_mdm = MdmEgressRegistry()
    loaded_erp = ErpConnectorRegistry()
    egress_rate_limits: dict[str, float] = {}
    if manifest_path is not None:
        parsed_manifest = validate_energy_connector_manifest_file(manifest_path)
        egress_rate_limits = extract_energy_egress_rate_limits(parsed_manifest)
        loaded_hes, loaded_mdm, loaded_erp = load_energy_connector_registries_from_manifest(
            manifest_path,
            http_client=context.http_client,
            soap_client=context.soap_client,
            claim_check_router=context.claim_check_router,
            delivery_executor=context.delivery_executor,
            gem_repo=context.gem_repo,
            parsed_manifest=parsed_manifest,
        )

    final_hes = hes_registry if hes_registry is not None else loaded_hes
    final_mdm = mdm_registry if mdm_registry is not None else loaded_mdm
    final_erp = erp_registry if erp_registry is not None else loaded_erp

    discovery_connector = GenericRestDiscoveryConnector(context.http_client)
    mdm_activities = MdmExtractActivities(
        hes_binding_repo=meter_hes_binding_repo,
        extraction_job_repo=extraction_job_repo,
        hes_registry=final_hes,
        object_storage=context.object_storage,
        mdm_registry=final_mdm,
    )
    gem_activities = GemCrosswalkActivities(gem_repo=context.gem_repo)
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
        object_storage=context.object_storage,
        batch_manifest_repo=batch_manifest_repo,
        meter_asset_repo=meter_asset_repo,
        hes_binding_repo=meter_hes_binding_repo,
        delivery_ledger_repo=context.delivery_ledger_repo,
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
        connection_repo=context.connection_repo,
        sync_run_repo=context.sync_run_repo,
        discovery_connector=discovery_connector,
        ingestor_registry=entity_ingestor_registry,
        raw_event_repo=context.raw_event_repo,
        object_storage=context.object_storage,
        secret_provider=context.secret_provider,
        oauth2_token_manager=context.oauth2_token_manager,
        mtls_configured=context.mtls_configured,
    )
    rest_hes_command_adapter = RestHesDeviceCommandAdapter(
        http_client=context.http_client,
        delivery_executor=context.delivery_executor,
        secret_provider=context.secret_provider,
        oauth2_token_manager=context.oauth2_token_manager,
        mtls_configured=context.mtls_configured,
    )
    kafka_hes_command_adapter = KafkaHesDeviceCommandAdapter(
        publisher=context.message_publisher,
        delivery_executor=context.delivery_executor,
    )
    hes_command_adapter = ConnectionRoutedHesCommandAdapter(
        connection_repo=context.connection_repo,
        rest_adapter=rest_hes_command_adapter,
        kafka_adapter=kafka_hes_command_adapter,
    )
    cis_billing_adapter = RestCisBillingAdapter(
        connection_repo=context.connection_repo,
        http_client=context.http_client,
        secret_provider=context.secret_provider,
        oauth2_token_manager=context.oauth2_token_manager,
        mtls_configured=context.mtls_configured,
    )
    mdm_callback_adapter = MdmCommandCallbackAdapter(
        connection_repo=context.connection_repo,
        http_client=context.http_client,
        kafka_publisher=context.message_publisher,
        delivery_executor=context.delivery_executor,
        secret_provider=context.secret_provider,
        oauth2_token_manager=context.oauth2_token_manager,
        mtls_configured=context.mtls_configured,
    )
    remote_disconnect_activities = RemoteDisconnectActivities(
        policy_repo=disconnect_policy_repo,
        command_repo=device_command_repo,
        raw_event_repo=context.raw_event_repo,
        object_storage=context.object_storage,
        meter_asset_repo=meter_asset_repo,
        meter_hes_binding_repo=meter_hes_binding_repo,
        service_point_repo=service_point_repo,
        consumer_repo=consumer_repo,
        meter_event_repo=meter_event_repo,
        hes_command_port=hes_command_adapter,
        cis_billing_port=cis_billing_adapter,
        mdm_callback_port=mdm_callback_adapter,
    )

    def _build_critical_handlers(temporal_client: Client) -> tuple[object, ...]:
        oms_publisher = ConnectionBackedOmsPublisher(
            connection_repo=context.connection_repo,
            http_client=context.http_client,
            delivery_executor=context.delivery_executor,
            secret_provider=context.secret_provider,
            oauth2_token_manager=context.oauth2_token_manager,
            mtls_configured=context.mtls_configured,
        )

        async def _resolve_client() -> Result[Client, DomainError]:
            return Result.ok(temporal_client)

        notification_trigger = TemporalNotificationDispatchTrigger(client_resolver=_resolve_client)
        escalation_activities = OutageEscalationActivities(
            meter_event_repo=meter_event_repo,
            oms_publisher=oms_publisher,
            notification_trigger=notification_trigger,
        )
        outage_batch_activities = OutageBatchActivities(
            meter_asset_repo=meter_asset_repo,
            meter_event_repo=meter_event_repo,
            oms_publisher=oms_publisher,
            raw_event_repo=context.raw_event_repo,
            object_storage=context.object_storage,
        )
        return (escalation_activities, outage_batch_activities)

    async def _discover_egress_slugs(
        connection_repo: ConnectionRepositoryPort,
    ) -> tuple[str, ...]:
        slugs: set[str] = set()
        all_conns = await connection_repo.list_connections()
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
                    "energy_worker_egress_slug_invalid_skipped",
                    connection_id=conn.id,
                    connection_slug=conn.slug,
                    vendor=conn.vendor,
                    error=str(exc),
                )
                continue
            slugs.add(candidate)
        return tuple(sorted(slugs))

    resolvers: Mapping[str, StreamCorrelationResolverPort] = MappingProxyType(
        {
            HES_COMMAND_RESPONSES_TRIGGER_NAME: DeviceCommandStreamCorrelationResolver(
                device_command_repo
            ),
        }
    )
    return WorkerModuleBundle(
        module_name=ENERGY_MODULE_NAME,
        activity_handlers=(
            mdm_activities,
            gem_activities,
            service_order_activities,
            work_order_activities,
            meter_asset_activities,
            replay_activities,
            connection_entity_sync_activities,
            remote_disconnect_activities,
        ),
        build_critical_handlers=_build_critical_handlers,
        static_egress_slugs=final_hes.registered_vendors,
        egress_rate_limits=MappingProxyType(egress_rate_limits),
        discover_egress_slugs_fn=_discover_egress_slugs,
        stream_correlation_resolvers=resolvers,
    )


def build_worker_module() -> WorkerModuleSpec:
    """Lazy factory referenced by ``energy.manifest.build_module``."""
    return WorkerModuleSpec(
        name=ENERGY_MODULE_NAME,
        workflow_modules=(energy_workflow_definitions,),
        build_bundle=build_energy_worker_bundle,
        validate_startup_config=validate_energy_startup_config,
    )


__all__ = [
    "DeviceCommandCorrelationLookupPort",
    "DeviceCommandStreamCorrelationResolver",
    "build_energy_worker_bundle",
    "build_worker_module",
    "validate_energy_startup_config",
]
