"""Energy 4-stage StageReplayProcessorPort factory."""

from __future__ import annotations

from energy_api_plugin.adapters.replay_processors.processors import (
    BronzeReplayProcessor,
    QuarantineReplayProcessor,
    SilverEgressReplayProcessor,
    SourceRefetchReplayProcessor,
)
from energy_api_plugin.ports import EnergyOpsStorePort, EnergyTemporalOpsPort
from http_api import PlatformOpsStorePort, ReplayWorkflowDispatcherPort
from replay import StageReplayProcessorPort
from storage import ObjectStoragePort


def build_energy_stage_processors(
    *,
    energy_ops_store: EnergyOpsStorePort,
    platform_ops_store: PlatformOpsStorePort,
    object_storage: ObjectStoragePort,
    temporal_ops: EnergyTemporalOpsPort | None,
    workflow_dispatcher: ReplayWorkflowDispatcherPort | None,
) -> tuple[StageReplayProcessorPort, ...]:
    """Assemble all 4 concrete Energy stage replay processors for UniversalReplayCoordinator."""
    return (
        SourceRefetchReplayProcessor(
            energy_ops_store=energy_ops_store,
            platform_ops_store=platform_ops_store,
            object_storage=object_storage,
            temporal_ops=temporal_ops,
            workflow_dispatcher=workflow_dispatcher,
        ),
        BronzeReplayProcessor(
            energy_ops_store=energy_ops_store,
            platform_ops_store=platform_ops_store,
            object_storage=object_storage,
            temporal_ops=temporal_ops,
            workflow_dispatcher=workflow_dispatcher,
        ),
        QuarantineReplayProcessor(
            energy_ops_store=energy_ops_store,
            platform_ops_store=platform_ops_store,
            object_storage=object_storage,
            temporal_ops=temporal_ops,
            workflow_dispatcher=workflow_dispatcher,
        ),
        SilverEgressReplayProcessor(
            energy_ops_store=energy_ops_store,
            platform_ops_store=platform_ops_store,
            object_storage=object_storage,
            temporal_ops=temporal_ops,
            workflow_dispatcher=workflow_dispatcher,
        ),
    )


__all__ = [
    "BronzeReplayProcessor",
    "QuarantineReplayProcessor",
    "SilverEgressReplayProcessor",
    "SourceRefetchReplayProcessor",
    "build_energy_stage_processors",
]
