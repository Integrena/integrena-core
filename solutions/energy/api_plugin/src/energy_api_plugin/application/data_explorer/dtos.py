"""Shared read/response DTOs and schema descriptors for Canonical Data Explorer."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from audit import RawEventAudit
from delivery_ledger import DeliveryLedgerEntry
from energy_api_plugin.ports import DataExplorerEntityKey
from energy_canonical import (
    BatchManifest,
    CanonicalSyncEntityType,
    Consumer,
    DeviceCommand,
    GridTopology,
    MeterAsset,
    MeterEvent,
    MeterHesBinding,
    OrphanCheckSummary,
    Premise,
    ServicePoint,
)
from entity_map import GlobalEntityMapEntry
from seedwork import JsonValue
from strace import TraceLineageItemDTO

NON_PII_LINEAGE_PAYLOAD_ENTITIES: frozenset[DataExplorerEntityKey] = frozenset(
    {
        DataExplorerEntityKey.METER_EVENTS,
        DataExplorerEntityKey.METER_ASSETS,
        DataExplorerEntityKey.METER_HES_BINDINGS,
        DataExplorerEntityKey.GRID_TOPOLOGY,
    }
)


class EntityStorageTier(StrEnum):
    """Physical storage tier backing a canonical explorer entity."""

    POSTGRES = "POSTGRES"
    LAKEHOUSE_PARQUET = "LAKEHOUSE_PARQUET"


class ColumnDataType(StrEnum):
    """Typed column rendering hints consumed by the Airtable Data Explorer UI."""

    STRING = "string"
    NUMBER = "number"
    INTEGER = "integer"
    BOOLEAN = "boolean"
    ENUM = "enum"
    BADGE = "badge"
    TIMESTAMP = "timestamp"


@dataclass(frozen=True)
class EntityColumnSpec:
    """Declarative metadata describing one canonical table column."""

    key: str
    label: str
    data_type: ColumnDataType
    primary: bool = False
    pii: bool = False
    filterable: bool = True
    sortable: bool = True
    hidden_by_default: bool = False


@dataclass(frozen=True)
class CanonicalEntitySpec:
    """Authoritative schema metadata for one Canonical Data Explorer entity."""

    entity_key: DataExplorerEntityKey
    label: str
    canonical_entity_type: CanonicalSyncEntityType | None
    primary_key: str
    storage_tier: EntityStorageTier
    pii_protected: bool
    columns: tuple[EntityColumnSpec, ...]
    type_code_override: str | None = None

    @property
    def canonical_type_label(self) -> str:
        if self.canonical_entity_type is not None:
            return self.canonical_entity_type.value
        return self.type_code_override or self.entity_key.value.upper()


@dataclass(frozen=True)
class DataRecordFieldDto:
    """Typed single column cell crossing the Data Explorer CQRS boundary."""

    key: str
    value: JsonValue


@dataclass(frozen=True)
class DataRecordRowDto:
    """Typed canonical table row DTO (serialized to JSON objects only at HTTP routers)."""

    fields: tuple[DataRecordFieldDto, ...]

    def to_dict(self) -> dict[str, JsonValue]:
        return {field.key: field.value for field in self.fields}


@dataclass(frozen=True)
class EntityCatalogEntryDto:
    """Entity catalog descriptor enriched with live total row count."""

    spec: CanonicalEntitySpec
    total_count: int


@dataclass(frozen=True)
class DataEntityRecordLineageDto:
    """Cross-entity links and 4-stage operational lineage for a single record."""

    consumer: Consumer | None = None
    premise: Premise | None = None
    service_point: ServicePoint | None = None
    meter_asset: MeterAsset | None = None
    hes_binding: MeterHesBinding | None = None
    grid_topology: GridTopology | None = None
    meter_event: MeterEvent | None = None
    device_command: DeviceCommand | None = None
    raw_event: RawEventAudit | None = None
    batches: tuple[BatchManifest, ...] = ()
    deliveries: tuple[DeliveryLedgerEntry, ...] = ()
    gem_entries: tuple[GlobalEntityMapEntry, ...] = ()
    traces: tuple[TraceLineageItemDTO, ...] = ()
    workflow_id: str | None = None


@dataclass(frozen=True)
class DataEntityRecordDetailDto:
    """Schema-driven single-record inspection response with lineage and PII state."""

    spec: CanonicalEntitySpec
    record_id: str
    pii_masked: bool
    data: DataRecordRowDto
    lineage: DataEntityRecordLineageDto


@dataclass(frozen=True)
class OrphanQualityReportDto:
    """Aggregated business-key referential integrity report across canonical entities."""

    total_orphan_count: int
    checks: tuple[OrphanCheckSummary, ...]
