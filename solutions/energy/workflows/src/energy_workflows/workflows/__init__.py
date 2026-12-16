"""100% deterministic Energy Solution Temporal workflows."""

from energy_workflows.workflows.connection_entity_sync import ConnectionEntitySyncWorkflow
from energy_workflows.workflows.mdm_hes_extract import (
    HesVendorExtractChildWorkflow,
    MdmHesExtractWorkflow,
)
from energy_workflows.workflows.meter_asset_sync import MeterAssetSyncWorkflow
from energy_workflows.workflows.outage_batch import OutageBatchWorkflow
from energy_workflows.workflows.outage_escalation_sweep import OutageEscalationSweepWorkflow
from energy_workflows.workflows.remote_disconnect_batch import RemoteDisconnectBatchWorkflow
from energy_workflows.workflows.replay import ReplayWorkflow
from energy_workflows.workflows.service_order_sync import ServiceOrderSyncWorkflow
from energy_workflows.workflows.work_order_sync import WorkOrderSyncWorkflow

ENERGY_PASSTHROUGH_MODULES: tuple[str, ...] = (
    "energy_canonical",
    "energy_workflows.contracts",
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
