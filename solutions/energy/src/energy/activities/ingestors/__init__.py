"""Entity-specific record ingestor handlers registered per CanonicalSyncEntityType."""

from __future__ import annotations

from canonical import (
    MeterAssetRepositoryPort,
    ServiceOrderRepositoryPort,
    WorkOrderRepositoryPort,
)
from energy.activities.ingestors.base import (
    EntityRecordIngestorPort,
    EntityRecordIngestorRegistry,
)
from energy.activities.ingestors.interval_reading_ingestor import IntervalReadingRecordIngestor
from energy.activities.ingestors.meter_asset_ingestor import MeterAssetRecordIngestor
from energy.activities.ingestors.service_order_ingestor import ServiceOrderRecordIngestor
from energy.activities.ingestors.work_order_ingestor import WorkOrderRecordIngestor


def build_default_entity_ingestor_registry(
    *,
    meter_asset_repo: MeterAssetRepositoryPort,
    service_order_repo: ServiceOrderRepositoryPort,
    work_order_repo: WorkOrderRepositoryPort,
) -> EntityRecordIngestorRegistry:
    """Assemble the default Strategy registry mapping canonical entity types to table ingestors."""
    return EntityRecordIngestorRegistry(
        (
            MeterAssetRecordIngestor(meter_asset_repo),
            ServiceOrderRecordIngestor(service_order_repo),
            WorkOrderRecordIngestor(work_order_repo),
            IntervalReadingRecordIngestor(),
        )
    )


__all__ = [
    "EntityRecordIngestorPort",
    "EntityRecordIngestorRegistry",
    "IntervalReadingRecordIngestor",
    "MeterAssetRecordIngestor",
    "ServiceOrderRecordIngestor",
    "WorkOrderRecordIngestor",
    "build_default_entity_ingestor_registry",
]
