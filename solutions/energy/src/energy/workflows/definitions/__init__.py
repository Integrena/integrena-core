"""100% deterministic Energy Solution Temporal workflows."""

from energy.workflows.definitions.connection_entity_sync import ConnectionEntitySyncWorkflow
from energy.workflows.definitions.mdm_hes_extract import (
    HesVendorExtractChildWorkflow,
    MdmHesExtractWorkflow,
)
from energy.workflows.definitions.meter_asset_sync import MeterAssetSyncWorkflow
from energy.workflows.definitions.outage_batch import OutageBatchWorkflow
from energy.workflows.definitions.outage_escalation_sweep import OutageEscalationSweepWorkflow
from energy.workflows.definitions.remote_disconnect_batch import RemoteDisconnectBatchWorkflow
from energy.workflows.definitions.replay import ReplayWorkflow
from energy.workflows.definitions.service_order_sync import ServiceOrderSyncWorkflow
from energy.workflows.definitions.work_order_sync import WorkOrderSyncWorkflow

ENERGY_PASSTHROUGH_MODULES: tuple[str, ...] = (
    "energy.entities.models",
    "energy.logic.rules",
    "energy.workflows.contracts",
)

__all__ = [
    "ENERGY_PASSTHROUGH_MODULES",
    "ConnectionEntitySyncWorkflow",
    "HesVendorExtractChildWorkflow",
    "MdmHesExtractWorkflow",
    "MeterAssetSyncWorkflow",
    "OutageBatchWorkflow",
    "OutageEscalationSweepWorkflow",
    "RemoteDisconnectBatchWorkflow",
    "ReplayWorkflow",
    "ServiceOrderSyncWorkflow",
    "WorkOrderSyncWorkflow",
]
