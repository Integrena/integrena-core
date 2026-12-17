"""Energy vertical ApiSolutionPlugin implementation (zero worker/pubsub/workflow deps)."""

from __future__ import annotations

from fastapi import APIRouter

from authz import CapabilityDescriptor, RoleDefinitionDTO
from connections import ConnectorCatalogItemDto, PipelineGraphSpec
from energy_api_plugin.adapters import (
    EnergyTemporalOpsAdapter,
    ParquetQuarantineQueryAdapter,
    ParquetSilverQueryAdapter,
    SqlAlchemyEnergyOpsStore,
    build_energy_stage_processors,
)
from energy_api_plugin.catalog import (
    ENERGY_CONNECTION_SYNC_WORKFLOW_NAME,
    ENERGY_REPLAY_WORKFLOW_NAME,
    ENERGY_WEBHOOK_COMMAND_WORKFLOWS,
    ENERGY_WORKFLOW_CATALOG,
    default_energy_pipeline_specs,
)
from energy_api_plugin.command_correlation import EnergyCommandCorrelationResolver
from energy_api_plugin.delivery_resolver import EnergyDeliveryWorkflowIdResolver
from energy_api_plugin.manifests import ENERGY_CONNECTOR_CATALOG
from energy_api_plugin.pipeline_metrics import EnergyPipelineMetricsProvider
from energy_api_plugin.routers import ENERGY_ROUTERS
from energy_api_plugin.state import ENERGY_STATE_KEY, EnergyApiState
from energy_api_plugin.workflow_enricher import EnergyWorkflowPipelineEnricher
from energy_api_plugin.workflow_presentation import EnergyWorkflowRunPresentationResolver
from energy_canonical import (
    CanonicalSyncEntityType,
    ConnectionCategory,
    DeliverySourceRefType,
)
from energy_store import (
    DatabaseProviderDeviceCommandRepository,
    DatabaseProviderDisconnectPolicyRepository,
    build_remote_disconnect_policy_descriptor,
)
from http_api import (
    ApiHttpPlugin,
    ApiPluginRuntimeContext,
    ApiPluginRuntimeExtensions,
)
from plugins.api import ApiSolutionPlugin
from policies import PolicyTypeDescriptor
from temporal.contracts import WorkflowCatalogEntryDto

ENERGY_PLUGIN_NAME = "energy"
ENERGY_API_TITLE = "Integrena Energy Operations Cockpit API"
ENERGY_ALLOWED_CONNECTION_CATEGORIES: frozenset[str] = frozenset(
    category.value for category in ConnectionCategory
)
ENERGY_SUPPORTED_CANONICAL_ENTITY_TYPES: frozenset[str] = frozenset(
    entity_type.value for entity_type in CanonicalSyncEntityType
)
ENERGY_NON_PII_DELIVERY_SOURCE_REF_TYPES: frozenset[str] = frozenset(
    {
        DeliverySourceRefType.BATCH.value,
        DeliverySourceRefType.EXTRACTION_SLICE.value,
        DeliverySourceRefType.METER_EVENT.value,
        DeliverySourceRefType.METER_EVENT_CLUSTER.value,
    }
)


class EnergyApiPlugin(ApiSolutionPlugin, ApiHttpPlugin):
    """Energy & Utilities vertical solution plugin for the pure-HTTP Cockpit API."""

    @property
    def name(self) -> str:
        return ENERGY_PLUGIN_NAME

    def display_title(self) -> str | None:
        return ENERGY_API_TITLE

    def connector_catalog(self) -> tuple[ConnectorCatalogItemDto, ...]:
        return ENERGY_CONNECTOR_CATALOG

    def allowed_connection_categories(self) -> frozenset[str]:
        return ENERGY_ALLOWED_CONNECTION_CATEGORIES

    def supported_canonical_entity_types(self) -> frozenset[str]:
        return ENERGY_SUPPORTED_CANONICAL_ENTITY_TYPES

    def non_pii_delivery_source_ref_types(self) -> frozenset[str]:
        return ENERGY_NON_PII_DELIVERY_SOURCE_REF_TYPES

    def workflow_catalog(self) -> tuple[WorkflowCatalogEntryDto, ...]:
        return ENERGY_WORKFLOW_CATALOG

    def webhook_command_workflows(self) -> frozenset[str]:
        return ENERGY_WEBHOOK_COMMAND_WORKFLOWS

    def pipeline_specs(self) -> tuple[PipelineGraphSpec, ...]:
        return default_energy_pipeline_specs()

    def policy_type_descriptors(self) -> tuple[PolicyTypeDescriptor, ...]:
        return (build_remote_disconnect_policy_descriptor(),)

    def capability_descriptors(self) -> tuple[CapabilityDescriptor, ...]:
        return ()

    def role_definitions(self) -> tuple[RoleDefinitionDTO, ...]:
        return ()

    def default_replay_workflow_name(self) -> str | None:
        return ENERGY_REPLAY_WORKFLOW_NAME

    def default_connection_sync_workflow_name(self) -> str | None:
        return ENERGY_CONNECTION_SYNC_WORKFLOW_NAME

    def build_http_routers(self) -> tuple[APIRouter, ...]:
        return ENERGY_ROUTERS

    def build_runtime_extensions(self, ctx: ApiPluginRuntimeContext) -> ApiPluginRuntimeExtensions:
        energy_ops_store = (
            SqlAlchemyEnergyOpsStore(db_provider=ctx.db_provider)
            if ctx.db_provider is not None
            else None
        )
        device_command_repo = (
            DatabaseProviderDeviceCommandRepository(db_provider=ctx.db_provider)
            if ctx.db_provider is not None
            else None
        )
        disconnect_policy_repo = (
            DatabaseProviderDisconnectPolicyRepository(db_provider=ctx.db_provider)
            if ctx.db_provider is not None
            else None
        )
        cmd_resolver = (
            EnergyCommandCorrelationResolver(command_repo=device_command_repo)
            if device_command_repo is not None
            else None
        )
        metrics_provider = (
            EnergyPipelineMetricsProvider(db_provider=ctx.db_provider)
            if ctx.db_provider is not None
            else None
        )
        quarantine_query = (
            ParquetQuarantineQueryAdapter(object_storage=ctx.object_storage)
            if ctx.object_storage is not None
            else None
        )
        silver_query = (
            ParquetSilverQueryAdapter(object_storage=ctx.object_storage)
            if ctx.object_storage is not None
            else None
        )
        temporal_ops = (
            EnergyTemporalOpsAdapter(
                workflow_query=ctx.workflow_query,
                replay_dispatcher=ctx.replay_dispatcher,
            )
            if ctx.workflow_query is not None or ctx.replay_dispatcher is not None
            else None
        )
        replay_processors = (
            build_energy_stage_processors(
                energy_ops_store=energy_ops_store,
                platform_ops_store=ctx.platform_ops_store,
                object_storage=ctx.object_storage,
                temporal_ops=temporal_ops,
                workflow_dispatcher=ctx.replay_dispatcher,
            )
            if (
                energy_ops_store is not None
                and ctx.platform_ops_store is not None
                and ctx.object_storage is not None
            )
            else ()
        )
        state = EnergyApiState(
            ops_store=energy_ops_store,
            object_storage=ctx.object_storage,
            quarantine_query=quarantine_query,
            silver_query=silver_query,
            temporal_ops=temporal_ops,
            ingress_dispatcher=ctx.ingress_dispatcher,
            connection_repo=ctx.connection_repo,
            disconnect_policy_repo=disconnect_policy_repo,
            device_command_repo=device_command_repo,
        )
        return ApiPluginRuntimeExtensions(
            command_correlation_resolver=cmd_resolver,
            pipeline_metrics_provider=metrics_provider,
            delivery_workflow_id_resolver=EnergyDeliveryWorkflowIdResolver(),
            workflow_pipeline_enricher=EnergyWorkflowPipelineEnricher(db_provider=ctx.db_provider),
            workflow_presentation_resolver=EnergyWorkflowRunPresentationResolver(),
            replay_processors=replay_processors,
            plugin_state={ENERGY_STATE_KEY: state},
        )


def build_energy_api_plugin() -> EnergyApiPlugin:
    """PEP 621 entry-point factory for ``integrena.api_plugins``."""
    return EnergyApiPlugin()
