"""API-container-only Energy module specification (loaded lazily via ModuleManifest.api_module_factory)."""

from __future__ import annotations

from energy.api.adapters import (
    EnergyTemporalOpsAdapter,
    ParquetQuarantineQueryAdapter,
    ParquetSilverQueryAdapter,
    SqlAlchemyEnergyOpsStore,
    build_energy_stage_processors,
)
from energy.api.command_correlation import EnergyCommandCorrelationResolver
from energy.api.delivery_resolver import EnergyDeliveryWorkflowIdResolver
from energy.api.pipeline_metrics import EnergyPipelineMetricsProvider
from energy.api.routers import ENERGY_ROUTERS
from energy.api.state import ENERGY_STATE_KEY, EnergyApiState
from energy.api.workflow_enricher import EnergyWorkflowPipelineEnricher
from energy.api.workflow_presentation import EnergyWorkflowRunPresentationResolver
from energy.entities.repositories import (
    DatabaseProviderDeviceCommandRepository,
    DatabaseProviderDisconnectPolicyRepository,
)
from energy.manifest import ENERGY_MODULE_NAME
from runtime.api import ApiHostContext, ApiModuleExtensions, ApiModuleSpec


def build_energy_api_extensions(ctx: ApiHostContext) -> ApiModuleExtensions:
    """Wire Energy Ops API read adapters, replay processors, and typed module state."""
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
    return ApiModuleExtensions(
        command_correlation_resolver=cmd_resolver,
        pipeline_metrics_provider=metrics_provider,
        delivery_workflow_id_resolver=EnergyDeliveryWorkflowIdResolver(),
        workflow_pipeline_enricher=EnergyWorkflowPipelineEnricher(db_provider=ctx.db_provider),
        workflow_presentation_resolver=EnergyWorkflowRunPresentationResolver(),
        replay_processors=replay_processors,
        module_state={ENERGY_STATE_KEY: state},
    )


def build_api_module() -> ApiModuleSpec:
    """Lazy factory referenced by ``energy.manifest.build_module``."""
    return ApiModuleSpec(
        name=ENERGY_MODULE_NAME,
        routers=ENERGY_ROUTERS,
        build_extensions=build_energy_api_extensions,
    )


__all__ = ["build_api_module", "build_energy_api_extensions"]
