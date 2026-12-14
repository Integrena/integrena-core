"""100% deterministic Energy Solution Temporal workflows."""

from energy.workflows.connection_entity_sync import ConnectionEntitySyncWorkflow
from energy.workflows.mdm_hes_extract import (
    HesVendorExtractChildWorkflow,
    MdmHesExtractWorkflow,
)
from energy.workflows.meter_asset_sync import MeterAssetSyncWorkflow
from energy.workflows.outage_batch import OutageBatchWorkflow
from energy.workflows.outage_escalation_sweep import OutageEscalationSweepWorkflow
from energy.workflows.replay import ReplayWorkflow
from energy.workflows.service_order_sync import ServiceOrderSyncWorkflow
from energy.workflows.work_order_sync import WorkOrderSyncWorkflow

ENERGY_PASSTHROUGH_MODULES: tuple[str, ...] = ("canonical", "energy.contracts")

__all__ = [
    "ENERGY_PASSTHROUGH_MODULES",
    "ConnectionEntitySyncWorkflow",
    "HesVendorExtractChildWorkflow",
    "MdmHesExtractWorkflow",
    "MeterAssetSyncWorkflow",
    "OutageBatchWorkflow",
    "OutageEscalationSweepWorkflow",
    "ReplayWorkflow",
    "ServiceOrderSyncWorkflow",
    "WorkOrderSyncWorkflow",
]
