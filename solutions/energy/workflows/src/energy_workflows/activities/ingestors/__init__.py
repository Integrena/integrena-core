"""Entity-specific record ingestor handlers registered per CanonicalSyncEntityType."""

from __future__ import annotations

from energy_canonical import (
    ConsumerRepositoryPort,
    GridTopologyRepositoryPort,
    MeterAssetRepositoryPort,
    MeterHesBindingRepositoryPort,
    PremiseRepositoryPort,
    ServiceOrderRepositoryPort,
    ServicePointRepositoryPort,
    WorkOrderRepositoryPort,
)
from energy_workflows.activities.ingestors.base import (
    EntityRecordIngestorPort,
    EntityRecordIngestorRegistry,
)
from energy_workflows.activities.ingestors.consumer_ingestor import ConsumerRecordIngestor
from energy_workflows.activities.ingestors.grid_topology_ingestor import (
    GridTopologyRecordIngestor,
)
from energy_workflows.activities.ingestors.interval_reading_ingestor import (
    IntervalReadingRecordIngestor,
)
from energy_workflows.activities.ingestors.meter_asset_ingestor import MeterAssetRecordIngestor
from energy_workflows.activities.ingestors.meter_hes_binding_ingestor import (
    MeterHesBindingRecordIngestor,
)
from energy_workflows.activities.ingestors.premise_ingestor import PremiseRecordIngestor
from energy_workflows.activities.ingestors.service_order_ingestor import (
    ServiceOrderRecordIngestor,
)
from energy_workflows.activities.ingestors.service_point_ingestor import (
    ServicePointRecordIngestor,
)
from energy_workflows.activities.ingestors.work_order_ingestor import WorkOrderRecordIngestor


def build_default_entity_ingestor_registry(
    *,
    consumer_repo: ConsumerRepositoryPort,
    premise_repo: PremiseRepositoryPort,
    service_point_repo: ServicePointRepositoryPort,
    meter_asset_repo: MeterAssetRepositoryPort,
    hes_binding_repo: MeterHesBindingRepositoryPort,
    grid_topology_repo: GridTopologyRepositoryPort,
    service_order_repo: ServiceOrderRepositoryPort,
    work_order_repo: WorkOrderRepositoryPort,
) -> EntityRecordIngestorRegistry:
    """Assemble the default Strategy registry mapping canonical entity types to table ingestors."""
    return EntityRecordIngestorRegistry(
        (
            ConsumerRecordIngestor(consumer_repo),
            PremiseRecordIngestor(premise_repo),
            ServicePointRecordIngestor(service_point_repo),
            MeterAssetRecordIngestor(meter_asset_repo),
            MeterHesBindingRecordIngestor(hes_binding_repo),
            GridTopologyRecordIngestor(grid_topology_repo),
            ServiceOrderRecordIngestor(service_order_repo),
            WorkOrderRecordIngestor(work_order_repo),
            IntervalReadingRecordIngestor(),
        )
    )


__all__ = [
    "ConsumerRecordIngestor",
    "EntityRecordIngestorPort",
    "EntityRecordIngestorRegistry",
    "GridTopologyRecordIngestor",
    "IntervalReadingRecordIngestor",
    "MeterAssetRecordIngestor",
    "MeterHesBindingRecordIngestor",
    "PremiseRecordIngestor",
    "ServiceOrderRecordIngestor",
    "ServicePointRecordIngestor",
    "WorkOrderRecordIngestor",
    "build_default_entity_ingestor_registry",
]
