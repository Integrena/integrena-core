"""Explicit SQLAlchemy 2.0 ORM models for the Energy Utility Cell canonical tables."""

from __future__ import annotations

from energy.entities.tables._commands import (
    DeviceCommandBatchRecord,
    DeviceCommandRecord,
)
from energy.entities.tables._ingestion import (
    BatchManifestRecord,
    ExtractionJobRecord,
    ExtractionSliceRecord,
    MeterEventRecord,
)
from energy.entities.tables._master import (
    ConsumerRecord,
    MeterAssetRecord,
    MeterHesBindingRecord,
    PremiseRecord,
    ServicePointRecord,
)
from energy.entities.tables._orders_grid import (
    GridTopologyRecord,
    ServiceOrderRecord,
    UtilityCalendarEventRecord,
    WorkOrderRecord,
)


def register_tables() -> None:
    """No-op hook invoked by ``runtime.migrate`` to ensure Energy ORM tables are registered."""


__all__ = [
    "BatchManifestRecord",
    "ConsumerRecord",
    "DeviceCommandBatchRecord",
    "DeviceCommandRecord",
    "ExtractionJobRecord",
    "ExtractionSliceRecord",
    "GridTopologyRecord",
    "MeterAssetRecord",
    "MeterEventRecord",
    "MeterHesBindingRecord",
    "PremiseRecord",
    "ServiceOrderRecord",
    "ServicePointRecord",
    "UtilityCalendarEventRecord",
    "WorkOrderRecord",
    "register_tables",
]
