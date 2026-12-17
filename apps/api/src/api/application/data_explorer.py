"""Schema-driven Canonical Data Explorer use cases, PII masking, and orphan quality checks."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import StrEnum

from api.ports import (
    AuthenticatedOperator,
    DataExplorerEntityKey,
    OpsStorePort,
    PiiVisibilityMode,
    RecordDetailSnapshot,
)
from audit import (
    OperatorAuditEntry,
    PlatformAuditAction,
    RawEventAudit,
)
from connections import ConnectionRepositoryPort
from delivery_ledger import DeliveryLedgerEntry
from energy_ami import (
    SilverQueryFilter,
    SilverReadingsQueryPort,
)
from energy_canonical import (
    BatchManifest,
    CanonicalSyncEntityType,
    ConnectionCategory,
    Consumer,
    DeviceCommand,
    GridTopology,
    MeterAsset,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterHesBinding,
    OrphanCheckSummary,
    Premise,
    ServiceOrder,
    ServicePoint,
    WorkOrder,
)
from entity_map import GlobalEntityMapEntry
from seedwork import (
    AuthorizationError,
    DomainError,
    JsonValue,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
    unfreeze_json_mapping,
)
from strace import TraceLineageItemDTO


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


_ENTITY_SPECS: tuple[CanonicalEntitySpec, ...] = (
    CanonicalEntitySpec(
        entity_key=DataExplorerEntityKey.CONSUMERS,
        label="Consumers",
        canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
        primary_key="account_number",
        storage_tier=EntityStorageTier.POSTGRES,
        pii_protected=True,
        columns=(
            EntityColumnSpec(
                "account_number", "Account Number", ColumnDataType.STRING, primary=True
            ),
            EntityColumnSpec("full_name", "Customer Name", ColumnDataType.STRING, pii=True),
            EntityColumnSpec("consumer_type", "Type", ColumnDataType.ENUM),
            EntityColumnSpec("email", "Email", ColumnDataType.STRING, pii=True),
            EntityColumnSpec("phone", "Phone", ColumnDataType.STRING, pii=True),
            EntityColumnSpec("billing_cycle", "Billing Cycle", ColumnDataType.STRING),
            EntityColumnSpec("lifecycle_status", "Lifecycle Status", ColumnDataType.BADGE),
            EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
        ),
    ),
    CanonicalEntitySpec(
        entity_key=DataExplorerEntityKey.PREMISES,
        label="Premises",
        canonical_entity_type=CanonicalSyncEntityType.PREMISE,
        primary_key="premise_code",
        storage_tier=EntityStorageTier.POSTGRES,
        pii_protected=True,
        columns=(
            EntityColumnSpec("premise_code", "Premise Code", ColumnDataType.STRING, primary=True),
            EntityColumnSpec("street_address", "Street Address", ColumnDataType.STRING, pii=True),
            EntityColumnSpec("city", "City", ColumnDataType.STRING),
            EntityColumnSpec("state_region", "State / Region", ColumnDataType.STRING),
            EntityColumnSpec("postal_code", "Postal Code", ColumnDataType.STRING),
            EntityColumnSpec("country_code", "Country", ColumnDataType.STRING),
            EntityColumnSpec("premise_type", "Premise Type", ColumnDataType.ENUM),
            EntityColumnSpec(
                "latitude", "Latitude", ColumnDataType.NUMBER, pii=True, hidden_by_default=True
            ),
            EntityColumnSpec(
                "longitude", "Longitude", ColumnDataType.NUMBER, pii=True, hidden_by_default=True
            ),
            EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
        ),
    ),
    CanonicalEntitySpec(
        entity_key=DataExplorerEntityKey.SERVICE_POINTS,
        label="Service Points",
        canonical_entity_type=CanonicalSyncEntityType.SERVICE_POINT,
        primary_key="service_point_code",
        storage_tier=EntityStorageTier.POSTGRES,
        pii_protected=False,
        columns=(
            EntityColumnSpec(
                "service_point_code", "Service Point Code", ColumnDataType.STRING, primary=True
            ),
            EntityColumnSpec("premise_code", "Premise Code", ColumnDataType.STRING),
            EntityColumnSpec("account_number", "Account Number", ColumnDataType.STRING),
            EntityColumnSpec("commodity_type", "Commodity", ColumnDataType.ENUM),
            EntityColumnSpec("voltage_level", "Voltage", ColumnDataType.STRING),
            EntityColumnSpec("service_class", "Service Class", ColumnDataType.STRING),
            EntityColumnSpec("lifecycle_status", "Lifecycle Status", ColumnDataType.BADGE),
            EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
        ),
    ),
    CanonicalEntitySpec(
        entity_key=DataExplorerEntityKey.METER_ASSETS,
        label="Meter Assets",
        canonical_entity_type=CanonicalSyncEntityType.METER_ASSET,
        primary_key="meter_serial",
        storage_tier=EntityStorageTier.POSTGRES,
        pii_protected=False,
        columns=(
            EntityColumnSpec("meter_serial", "Meter Serial", ColumnDataType.STRING, primary=True),
            EntityColumnSpec("service_point_code", "Service Point", ColumnDataType.STRING),
            EntityColumnSpec("manufacturer", "Manufacturer", ColumnDataType.STRING),
            EntityColumnSpec("model_code", "Model", ColumnDataType.STRING),
            EntityColumnSpec("iana_timezone", "Timezone", ColumnDataType.STRING),
            EntityColumnSpec("multiplier", "CT/PT Multiplier", ColumnDataType.NUMBER),
            EntityColumnSpec("register_digits", "Register Digits", ColumnDataType.INTEGER),
            EntityColumnSpec("is_solar_bidirectional", "Solar Bi-Dir", ColumnDataType.BOOLEAN),
            EntityColumnSpec("lifecycle_status", "Lifecycle Status", ColumnDataType.BADGE),
            EntityColumnSpec("effective_from_utc", "Effective From", ColumnDataType.TIMESTAMP),
        ),
    ),
    CanonicalEntitySpec(
        entity_key=DataExplorerEntityKey.METER_HES_BINDINGS,
        label="Meter HES Bindings",
        canonical_entity_type=CanonicalSyncEntityType.METER_HES_BINDING,
        primary_key="meter_serial",
        storage_tier=EntityStorageTier.POSTGRES,
        pii_protected=False,
        columns=(
            EntityColumnSpec("meter_serial", "Meter Serial", ColumnDataType.STRING, primary=True),
            EntityColumnSpec("hes_vendor", "HES Vendor", ColumnDataType.ENUM),
            EntityColumnSpec("hes_endpoint_key", "HES Endpoint", ColumnDataType.STRING),
            EntityColumnSpec("hes_device_id", "HES Device ID", ColumnDataType.STRING),
            EntityColumnSpec("protocol", "Protocol", ColumnDataType.ENUM),
            EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
        ),
    ),
    CanonicalEntitySpec(
        entity_key=DataExplorerEntityKey.GRID_TOPOLOGY,
        label="Grid Topology",
        canonical_entity_type=CanonicalSyncEntityType.GRID_TOPOLOGY,
        primary_key="service_point_code",
        storage_tier=EntityStorageTier.POSTGRES,
        pii_protected=False,
        columns=(
            EntityColumnSpec(
                "service_point_code", "Service Point Code", ColumnDataType.STRING, primary=True
            ),
            EntityColumnSpec("substation_id", "Substation ID", ColumnDataType.STRING),
            EntityColumnSpec("feeder_id", "Feeder ID", ColumnDataType.STRING),
            EntityColumnSpec("transformer_id", "Transformer ID", ColumnDataType.STRING),
            EntityColumnSpec("phase_configuration", "Phase", ColumnDataType.ENUM),
            EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
        ),
    ),
    CanonicalEntitySpec(
        entity_key=DataExplorerEntityKey.SERVICE_ORDERS,
        label="Service Orders",
        canonical_entity_type=CanonicalSyncEntityType.SERVICE_ORDER,
        primary_key="external_order_id",
        storage_tier=EntityStorageTier.POSTGRES,
        pii_protected=False,
        columns=(
            EntityColumnSpec(
                "external_order_id", "External Order ID", ColumnDataType.STRING, primary=True
            ),
            EntityColumnSpec("order_type", "Order Type", ColumnDataType.ENUM),
            EntityColumnSpec("service_point_id", "Service Point", ColumnDataType.STRING),
            EntityColumnSpec("meter_serial", "Meter Serial", ColumnDataType.STRING),
            EntityColumnSpec("premise_id", "Premise", ColumnDataType.STRING),
            EntityColumnSpec("status", "Status", ColumnDataType.BADGE),
            EntityColumnSpec("requested_at_utc", "Requested At", ColumnDataType.TIMESTAMP),
            EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
        ),
    ),
    CanonicalEntitySpec(
        entity_key=DataExplorerEntityKey.WORK_ORDERS,
        label="Work Orders",
        canonical_entity_type=CanonicalSyncEntityType.WORK_ORDER,
        primary_key="external_work_order_id",
        storage_tier=EntityStorageTier.POSTGRES,
        pii_protected=False,
        columns=(
            EntityColumnSpec(
                "external_work_order_id",
                "External Work Order ID",
                ColumnDataType.STRING,
                primary=True,
            ),
            EntityColumnSpec("work_type", "Work Type", ColumnDataType.STRING),
            EntityColumnSpec("service_point_id", "Service Point", ColumnDataType.STRING),
            EntityColumnSpec("meter_serial", "Meter Serial", ColumnDataType.STRING),
            EntityColumnSpec("priority", "Priority", ColumnDataType.INTEGER),
            EntityColumnSpec("assigned_crew", "Assigned Crew", ColumnDataType.STRING),
            EntityColumnSpec("status", "Status", ColumnDataType.BADGE),
            EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
        ),
    ),
    CanonicalEntitySpec(
        entity_key=DataExplorerEntityKey.METER_EVENTS,
        label="Meter Events",
        canonical_entity_type=None,
        type_code_override="METER_EVENT",
        primary_key="external_event_id",
        storage_tier=EntityStorageTier.POSTGRES,
        pii_protected=False,
        columns=(
            EntityColumnSpec(
                "external_event_id", "External Event ID", ColumnDataType.STRING, primary=True
            ),
            EntityColumnSpec("meter_serial", "Meter Serial", ColumnDataType.STRING),
            EntityColumnSpec("event_category", "Category", ColumnDataType.BADGE),
            EntityColumnSpec(
                "event_type_code",
                "Event Code",
                ColumnDataType.STRING,
                hidden_by_default=True,
            ),
            EntityColumnSpec("hes_vendor", "HES Vendor", ColumnDataType.ENUM),
            EntityColumnSpec("severity", "Severity", ColumnDataType.BADGE),
            EntityColumnSpec("status", "Status", ColumnDataType.BADGE),
            EntityColumnSpec("feeder_id", "Feeder", ColumnDataType.STRING),
            EntityColumnSpec("transformer_id", "Transformer", ColumnDataType.STRING),
            EntityColumnSpec("service_point_id", "Service Point", ColumnDataType.STRING),
            EntityColumnSpec("detected_at_utc", "Detected At", ColumnDataType.TIMESTAMP),
            EntityColumnSpec(
                "escalated_at_utc",
                "Escalated At",
                ColumnDataType.TIMESTAMP,
                hidden_by_default=True,
            ),
            EntityColumnSpec(
                "resolved_at_utc",
                "Resolved At",
                ColumnDataType.TIMESTAMP,
                hidden_by_default=True,
            ),
            EntityColumnSpec(
                "escalation_group_workflow_id",
                "Escalation Workflow",
                ColumnDataType.STRING,
                hidden_by_default=True,
            ),
            EntityColumnSpec(
                "details_json",
                "Event Details",
                ColumnDataType.STRING,
                filterable=False,
                sortable=False,
                hidden_by_default=True,
            ),
        ),
    ),
    CanonicalEntitySpec(
        entity_key=DataExplorerEntityKey.DEVICE_COMMANDS,
        label="Device Commands",
        canonical_entity_type=None,
        type_code_override="DEVICE_COMMAND",
        primary_key="external_command_id",
        storage_tier=EntityStorageTier.POSTGRES,
        pii_protected=True,
        columns=(
            EntityColumnSpec(
                "external_command_id", "External Command ID", ColumnDataType.STRING, primary=True
            ),
            EntityColumnSpec("meter_serial", "Meter Serial", ColumnDataType.STRING),
            EntityColumnSpec("account_number", "Account Number", ColumnDataType.STRING, pii=True),
            EntityColumnSpec("hes_vendor", "HES Vendor", ColumnDataType.ENUM),
            EntityColumnSpec("hes_transport", "HES Transport", ColumnDataType.ENUM),
            EntityColumnSpec("hes_dispatch_mode", "Dispatch Mode", ColumnDataType.ENUM),
            EntityColumnSpec("status", "Status", ColumnDataType.BADGE),
            EntityColumnSpec("outcome_reason_code", "Reason Code", ColumnDataType.BADGE),
            EntityColumnSpec("outcome_detail", "Outcome Detail", ColumnDataType.STRING),
            EntityColumnSpec("dispatched_at_utc", "Dispatched At", ColumnDataType.TIMESTAMP),
            EntityColumnSpec("completed_at_utc", "Completed At", ColumnDataType.TIMESTAMP),
            EntityColumnSpec(
                "expires_at_utc",
                "Expires At",
                ColumnDataType.TIMESTAMP,
                hidden_by_default=True,
            ),
        ),
    ),
    CanonicalEntitySpec(
        entity_key=DataExplorerEntityKey.INTERVAL_READINGS,
        label="Interval Readings",
        canonical_entity_type=CanonicalSyncEntityType.INTERVAL_READINGS,
        primary_key="meter_serial",
        storage_tier=EntityStorageTier.LAKEHOUSE_PARQUET,
        pii_protected=False,
        columns=(
            EntityColumnSpec("meter_serial", "Meter Serial", ColumnDataType.STRING, primary=True),
            EntityColumnSpec("measured_at_utc", "Measured At", ColumnDataType.TIMESTAMP),
            EntityColumnSpec("obis_code", "OBIS Code", ColumnDataType.STRING),
            EntityColumnSpec("reading_kind", "Reading Kind", ColumnDataType.ENUM),
            EntityColumnSpec("value", "Value", ColumnDataType.NUMBER),
            EntityColumnSpec("unit", "Unit", ColumnDataType.STRING),
            EntityColumnSpec("quality_flag", "Quality", ColumnDataType.BADGE),
            EntityColumnSpec("source_hes", "Source HES", ColumnDataType.ENUM),
            EntityColumnSpec("source_batch_id", "Source Batch ID", ColumnDataType.STRING),
        ),
    ),
)

_ENTITY_SPEC_BY_KEY: dict[DataExplorerEntityKey, CanonicalEntitySpec] = {
    spec.entity_key: spec for spec in _ENTITY_SPECS
}
_ENTITY_SPEC_BY_CANONICAL_TYPE: dict[CanonicalSyncEntityType, CanonicalEntitySpec] = {
    spec.canonical_entity_type: spec
    for spec in _ENTITY_SPECS
    if spec.canonical_entity_type is not None
}


def resolve_entity_spec(entity_key: DataExplorerEntityKey | str) -> CanonicalEntitySpec | None:
    """Resolve canonical entity catalog spec by plural key."""
    if isinstance(entity_key, DataExplorerEntityKey):
        return _ENTITY_SPEC_BY_KEY.get(entity_key)
    try:
        key_enum = DataExplorerEntityKey(entity_key.strip().lower())
    except ValueError:
        return None
    return _ENTITY_SPEC_BY_KEY.get(key_enum)


def resolve_entity_spec_for_canonical_type(
    canonical_type: CanonicalSyncEntityType | str,
) -> CanonicalEntitySpec | None:
    """Resolve canonical entity catalog spec by singular CanonicalSyncEntityType."""
    if isinstance(canonical_type, CanonicalSyncEntityType):
        return _ENTITY_SPEC_BY_CANONICAL_TYPE.get(canonical_type)
    try:
        type_enum = CanonicalSyncEntityType(canonical_type.strip().upper())
    except ValueError:
        return None
    return _ENTITY_SPEC_BY_CANONICAL_TYPE.get(type_enum)


def _mask_name(value: str) -> str:
    parts = [p for p in value.strip().split() if p]
    if not parts:
        return "***"
    return " ".join(f"{part[0]}***" for part in parts)


def _mask_email(value: str | None) -> str | None:
    if value is None or "@" not in value:
        return None if value is None else "***"
    local, domain = value.split("@", 1)
    prefix = local[:2] if len(local) >= 2 else local[:1]
    return f"{prefix}***@{domain}"


def _mask_phone(value: str | None) -> str | None:
    if value is None:
        return None
    digits = "".join(ch for ch in value if ch.isdigit())
    suffix = digits[-4:] if len(digits) >= 4 else "***"
    return f"***-***-{suffix}"


def _mask_address(value: str | None) -> str | None:
    if value is None:
        return None
    parts = value.strip().split()
    if len(parts) <= 1:
        return "***"
    return f"*** {' '.join(parts[1:])}"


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


def _row(*pairs: tuple[str, JsonValue]) -> DataRecordRowDto:
    return DataRecordRowDto(fields=tuple(DataRecordFieldDto(key=k, value=v) for k, v in pairs))


def _serialize_consumer(item: Consumer, *, visibility_mode: PiiVisibilityMode) -> DataRecordRowDto:
    unmasked = visibility_mode is PiiVisibilityMode.UNMASKED
    return _row(
        ("id", item.id),
        ("account_number", item.account_number),
        ("full_name", item.full_name if unmasked else _mask_name(item.full_name)),
        ("consumer_type", item.consumer_type.value),
        ("email", item.email if unmasked else _mask_email(item.email)),
        ("phone", item.phone if unmasked else _mask_phone(item.phone)),
        ("billing_cycle", item.billing_cycle),
        ("lifecycle_status", item.lifecycle_status.value),
        (
            "effective_from_utc",
            item.effective_from_utc.isoformat() if item.effective_from_utc else None,
        ),
        ("source_connection_id", item.source_connection_id),
        ("source_event_id", item.source_event_id),
        ("updated_at_utc", item.updated_at_utc.isoformat() if item.updated_at_utc else None),
    )


def _serialize_premise(item: Premise, *, visibility_mode: PiiVisibilityMode) -> DataRecordRowDto:
    unmasked = visibility_mode is PiiVisibilityMode.UNMASKED
    return _row(
        ("id", item.id),
        ("premise_code", item.premise_code),
        ("street_address", item.street_address if unmasked else _mask_address(item.street_address)),
        ("city", item.city),
        ("state_region", item.state_region),
        ("postal_code", item.postal_code),
        ("country_code", item.country_code),
        ("premise_type", item.premise_type.value if item.premise_type else None),
        ("latitude", float(item.latitude) if (unmasked and item.latitude is not None) else None),
        ("longitude", float(item.longitude) if (unmasked and item.longitude is not None) else None),
        ("source_connection_id", item.source_connection_id),
        ("source_event_id", item.source_event_id),
        ("updated_at_utc", item.updated_at_utc.isoformat() if item.updated_at_utc else None),
    )


def _serialize_service_point(item: ServicePoint) -> DataRecordRowDto:
    return _row(
        ("id", item.id),
        ("service_point_code", item.service_point_code),
        ("premise_code", item.premise_code),
        ("account_number", item.account_number),
        ("commodity_type", item.commodity_type.value),
        ("voltage_level", item.voltage_level),
        ("service_class", item.service_class),
        ("lifecycle_status", item.lifecycle_status.value),
        ("source_connection_id", item.source_connection_id),
        ("source_event_id", item.source_event_id),
        ("updated_at_utc", item.updated_at_utc.isoformat() if item.updated_at_utc else None),
    )


def _serialize_meter_asset(item: MeterAsset) -> DataRecordRowDto:
    return _row(
        ("id", item.id),
        ("meter_serial", item.meter_serial),
        ("service_point_code", item.service_point_code),
        ("manufacturer", item.manufacturer),
        ("model_code", item.model_code),
        ("iana_timezone", item.iana_timezone),
        ("multiplier", float(item.multiplier)),
        ("register_digits", item.register_digits),
        ("is_solar_bidirectional", item.is_solar_bidirectional),
        ("lifecycle_status", item.lifecycle_status.value),
        ("effective_from_utc", item.effective_from_utc.isoformat()),
        (
            "effective_to_utc",
            item.effective_to_utc.isoformat() if item.effective_to_utc else None,
        ),
        ("is_current", item.is_current),
        ("source_connection_id", item.source_connection_id),
        ("source_event_id", item.source_event_id),
    )


def _serialize_hes_binding(item: MeterHesBinding) -> DataRecordRowDto:
    return _row(
        ("id", item.id),
        ("meter_serial", item.meter_serial),
        ("hes_vendor", item.hes_vendor),
        ("hes_endpoint_key", item.hes_endpoint_key),
        ("hes_device_id", item.hes_device_id),
        ("protocol", item.protocol),
        ("source_connection_id", item.source_connection_id),
        ("source_event_id", item.source_event_id),
        ("updated_at_utc", item.updated_at_utc.isoformat() if item.updated_at_utc else None),
    )


def _serialize_grid_topology(item: GridTopology) -> DataRecordRowDto:
    return _row(
        ("id", item.id),
        ("service_point_code", item.service_point_code),
        ("substation_id", item.substation_id),
        ("feeder_id", item.feeder_id),
        ("transformer_id", item.transformer_id),
        (
            "phase_configuration",
            item.phase_configuration.value if item.phase_configuration else None,
        ),
        ("source_connection_id", item.source_connection_id),
        ("source_event_id", item.source_event_id),
        ("updated_at_utc", item.updated_at_utc.isoformat() if item.updated_at_utc else None),
    )


def _serialize_service_order(item: ServiceOrder) -> DataRecordRowDto:
    return _row(
        ("id", item.id),
        ("external_order_id", item.external_order_id),
        ("order_type", item.order_type.value),
        ("service_point_id", item.service_point_id),
        ("meter_serial", item.meter_serial),
        ("premise_id", item.premise_id),
        ("status", item.status.value),
        ("correlation_id", item.correlation_id),
        ("source_connection_id", item.source_connection_id),
        ("source_event_id", item.source_event_id),
        ("requested_at_utc", item.requested_at_utc.isoformat()),
        ("updated_at_utc", item.updated_at_utc.isoformat()),
        ("completed_at_utc", item.completed_at_utc.isoformat() if item.completed_at_utc else None),
    )


def _serialize_work_order(item: WorkOrder) -> DataRecordRowDto:
    return _row(
        ("id", item.id),
        ("external_work_order_id", item.external_work_order_id),
        ("work_type", item.work_type),
        ("service_point_id", item.service_point_id),
        ("meter_serial", item.meter_serial),
        ("premise_id", item.premise_id),
        ("priority", int(item.priority)),
        ("assigned_crew", item.assigned_crew),
        ("status", item.status.value),
        ("correlation_id", item.correlation_id),
        ("source_connection_id", item.source_connection_id),
        ("source_event_id", item.source_event_id),
        ("created_at_utc", item.created_at_utc.isoformat()),
        ("updated_at_utc", item.updated_at_utc.isoformat()),
        ("completed_at_utc", item.completed_at_utc.isoformat() if item.completed_at_utc else None),
    )


def _serialize_meter_event(item: MeterEvent) -> DataRecordRowDto:
    return _row(
        ("id", item.id),
        ("external_event_id", item.external_event_id),
        ("meter_serial", item.meter_serial),
        ("event_category", item.event_category.value),
        ("event_type_code", item.event_type_code),
        ("hes_vendor", item.hes_vendor),
        ("severity", item.severity.value),
        ("status", item.status.value),
        ("feeder_id", item.feeder_id),
        ("transformer_id", item.transformer_id),
        ("service_point_id", item.service_point_id),
        (
            "details_json",
            unfreeze_json_mapping(item.details_json) if item.details_json is not None else None,
        ),
        ("detected_at_utc", item.detected_at_utc.isoformat()),
        ("escalated_at_utc", item.escalated_at_utc.isoformat() if item.escalated_at_utc else None),
        ("resolved_at_utc", item.resolved_at_utc.isoformat() if item.resolved_at_utc else None),
        ("escalation_group_workflow_id", item.escalation_group_workflow_id),
    )


NON_PII_LINEAGE_PAYLOAD_ENTITIES: frozenset[DataExplorerEntityKey] = frozenset(
    {
        DataExplorerEntityKey.METER_EVENTS,
        DataExplorerEntityKey.METER_ASSETS,
        DataExplorerEntityKey.METER_HES_BINDINGS,
        DataExplorerEntityKey.GRID_TOPOLOGY,
    }
)


def _serialize_device_command(
    item: DeviceCommand,
    *,
    visibility_mode: PiiVisibilityMode,
) -> DataRecordRowDto:
    unmasked = visibility_mode is PiiVisibilityMode.UNMASKED
    return _row(
        ("id", item.id),
        ("batch_id", item.batch_id),
        ("external_command_id", item.external_command_id),
        ("meter_serial", item.meter_serial),
        ("service_point_code", item.service_point_code),
        ("account_number", item.account_number if unmasked else None),
        ("hes_vendor", item.hes_vendor),
        ("hes_connection_id", item.hes_connection_id),
        ("hes_transport", item.hes_transport.value if item.hes_transport else None),
        ("hes_device_id", item.hes_device_id),
        ("hes_command_id", item.hes_command_id),
        ("hes_dispatch_mode", item.hes_dispatch_mode.value if item.hes_dispatch_mode else None),
        ("status", item.status.value),
        (
            "outcome_reason_code",
            item.outcome_reason_code.value if item.outcome_reason_code else None,
        ),
        ("outcome_detail", item.outcome_detail),
        ("rule_evaluation_json", item.rule_evaluation_json if unmasked else None),
        ("late_callback_json", item.late_callback_json if unmasked else None),
        ("hes_delivery_ledger_id", item.hes_delivery_ledger_id),
        ("mdm_callback_delivery_id", item.mdm_callback_delivery_id),
        (
            "dispatched_at_utc",
            item.dispatched_at_utc.isoformat() if item.dispatched_at_utc else None,
        ),
        ("expires_at_utc", item.expires_at_utc.isoformat()),
        (
            "completed_at_utc",
            item.completed_at_utc.isoformat() if item.completed_at_utc else None,
        ),
    )


def _to_json_scalar(val: object) -> JsonValue:
    if val is None or isinstance(val, (str, int, float, bool)):
        return val
    if isinstance(val, datetime):
        return (
            val.astimezone(UTC) if val.tzinfo is not None else val.replace(tzinfo=UTC)
        ).isoformat()
    if isinstance(val, date):
        return val.isoformat()
    if isinstance(val, Decimal):
        return float(val)
    return str(val)


@dataclass(frozen=True)
class EntityCatalogEntryDto:
    """Entity catalog descriptor enriched with live total row count."""

    spec: CanonicalEntitySpec
    total_count: int


@dataclass(frozen=True)
class ListDataEntityRecordsQuery:
    """Co-located query DTO for listing schema-driven canonical records."""

    entity_key: DataExplorerEntityKey | str
    query: str | None = None
    connection_id: str | None = None
    event_category: MeterEventCategory | None = None
    severity: MeterEventSeverity | None = None
    status: str | None = None
    hes_vendor: str | None = None
    batch_id: str | None = None
    obis_code: str | None = None
    limit: int = 50
    offset: int = 0
    visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED


@dataclass(frozen=True)
class ListDataEntityRecordsResultDto:
    """Schema-driven Data Explorer tabular page response."""

    spec: CanonicalEntitySpec
    total_count: int
    limit: int
    offset: int
    pii_masked: bool
    rows: tuple[DataRecordRowDto, ...]


@dataclass(frozen=True)
class GetDataEntityRecordDetailQuery:
    """Co-located query DTO for loading one canonical record + 4-stage lineage."""

    entity_key: DataExplorerEntityKey | str
    record_id: str
    expected_connection_id: str | None = None
    visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED


@dataclass(frozen=True)
class ListConnectionEntityRecordsQuery:
    """Co-located query DTO for schema-driven records scoped to a subscribed connection entity."""

    connection_id: str
    entity_id: str
    query: str | None = None
    status: str | None = None
    hes_vendor: str | None = None
    batch_id: str | None = None
    obis_code: str | None = None
    limit: int = 50
    offset: int = 0
    visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED


@dataclass(frozen=True)
class GetConnectionEntityRecordDetailQuery:
    """Co-located query DTO for inspecting one record scoped to a connection entity."""

    connection_id: str
    entity_id: str
    record_id: str
    visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED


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


class ListDataEntitiesUseCase:
    """Return the canonical entity catalog with live record counts."""

    def __init__(self, *, ops_store: OpsStorePort) -> None:
        self._ops_store = ops_store

    async def execute(self) -> Result[tuple[EntityCatalogEntryDto, ...], DomainError]:
        raw_counts = await self._ops_store.get_entity_catalog_counts()
        return Result.ok(
            tuple(
                EntityCatalogEntryDto(
                    spec=spec,
                    total_count=raw_counts.get(spec.entity_key.value, 0),
                )
                for spec in _ENTITY_SPECS
            )
        )


class ListDataEntityRecordsUseCase:
    """List paginated schema-driven rows for any canonical entity and audit unmasked PII reads."""

    def __init__(
        self,
        *,
        ops_store: OpsStorePort,
        silver_query: SilverReadingsQueryPort | None = None,
        connection_repo: ConnectionRepositoryPort | None = None,
    ) -> None:
        self._ops_store = ops_store
        self._silver_query = silver_query
        self._connections = connection_repo

    async def _audit_unmasked_list_if_required(
        self,
        *,
        spec: CanonicalEntitySpec,
        query: ListDataEntityRecordsQuery,
        operator: AuthenticatedOperator | None,
        safe_limit: int,
        safe_offset: int,
        row_count: int,
    ) -> DomainError | None:
        if not spec.pii_protected or query.visibility_mode is not PiiVisibilityMode.UNMASKED:
            return None
        if operator is None:
            return AuthorizationError(
                code="PII_AUDIT_OPERATOR_REQUIRED",
                message="Authenticated operator context is required for unmasked PII access.",
                remediation_hint="Pass AuthenticatedOperator when requesting UNMASKED PII.",
            )
        meta = operator.audit_context_metadata()
        meta["entity_key"] = spec.entity_key.value
        meta["access_mode"] = "list"
        meta["limit"] = str(safe_limit)
        meta["offset"] = str(safe_offset)
        meta["row_count"] = str(row_count)
        if query.connection_id and query.connection_id.strip():
            meta["connection_id"] = query.connection_id.strip()
        audit_res = await self._ops_store.append_audit_log(
            OperatorAuditEntry.create(
                actor_subject=operator.subject,
                action=PlatformAuditAction.PII_RECORD_VIEW.value,
                resource_type=f"data:{spec.entity_key.value}",
                resource_id="*list",
                reason=(
                    f"Operator viewed unmasked {spec.entity_key.value} list page "
                    f"({row_count} rows)."
                ),
                metadata=meta,
            )
        )
        return audit_res.unwrap_err() if audit_res.is_err else None

    async def execute(
        self,
        query: ListDataEntityRecordsQuery,
        *,
        operator: AuthenticatedOperator | None = None,
    ) -> Result[ListDataEntityRecordsResultDto, DomainError]:
        spec = resolve_entity_spec(query.entity_key)
        if spec is None:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_ENTITY",
                    message=f"Unknown canonical entity key '{query.entity_key}'.",
                    remediation_hint="Use /api/v1/data/entities to discover valid entity keys.",
                )
            )
        safe_limit = max(1, min(query.limit, 200))
        safe_offset = max(0, query.offset)
        pii_masked = spec.pii_protected and query.visibility_mode is not PiiVisibilityMode.UNMASKED

        if spec.entity_key is DataExplorerEntityKey.CONSUMERS:
            page_c = await self._ops_store.list_consumers(
                query=query.query,
                status=query.status,
                source_connection_id=query.connection_id,
                limit=safe_limit,
                offset=safe_offset,
            )
            rows_c = tuple(
                _serialize_consumer(item, visibility_mode=query.visibility_mode)
                for item in page_c.items
            )
            audit_err = await self._audit_unmasked_list_if_required(
                spec=spec,
                query=query,
                operator=operator,
                safe_limit=safe_limit,
                safe_offset=safe_offset,
                row_count=len(rows_c),
            )
            if audit_err is not None:
                return Result.fail(audit_err)
            return Result.ok(
                ListDataEntityRecordsResultDto(
                    spec=spec,
                    total_count=page_c.total_count,
                    limit=safe_limit,
                    offset=safe_offset,
                    pii_masked=pii_masked,
                    rows=rows_c,
                )
            )
        if spec.entity_key is DataExplorerEntityKey.PREMISES:
            page_p = await self._ops_store.list_premises(
                query=query.query,
                source_connection_id=query.connection_id,
                limit=safe_limit,
                offset=safe_offset,
            )
            rows_p = tuple(
                _serialize_premise(item, visibility_mode=query.visibility_mode)
                for item in page_p.items
            )
            audit_err = await self._audit_unmasked_list_if_required(
                spec=spec,
                query=query,
                operator=operator,
                safe_limit=safe_limit,
                safe_offset=safe_offset,
                row_count=len(rows_p),
            )
            if audit_err is not None:
                return Result.fail(audit_err)
            return Result.ok(
                ListDataEntityRecordsResultDto(
                    spec=spec,
                    total_count=page_p.total_count,
                    limit=safe_limit,
                    offset=safe_offset,
                    pii_masked=pii_masked,
                    rows=rows_p,
                )
            )
        if spec.entity_key is DataExplorerEntityKey.SERVICE_POINTS:
            page_sp = await self._ops_store.list_service_points(
                query=query.query,
                status=query.status,
                source_connection_id=query.connection_id,
                limit=safe_limit,
                offset=safe_offset,
            )
            return Result.ok(
                ListDataEntityRecordsResultDto(
                    spec=spec,
                    total_count=page_sp.total_count,
                    limit=safe_limit,
                    offset=safe_offset,
                    pii_masked=False,
                    rows=tuple(_serialize_service_point(item) for item in page_sp.items),
                )
            )
        if spec.entity_key is DataExplorerEntityKey.METER_ASSETS:
            page_m = await self._ops_store.list_meter_assets(
                query=query.query,
                status=query.status,
                source_connection_id=query.connection_id,
                limit=safe_limit,
                offset=safe_offset,
            )
            return Result.ok(
                ListDataEntityRecordsResultDto(
                    spec=spec,
                    total_count=page_m.total_count,
                    limit=safe_limit,
                    offset=safe_offset,
                    pii_masked=False,
                    rows=tuple(_serialize_meter_asset(item) for item in page_m.items),
                )
            )
        if spec.entity_key is DataExplorerEntityKey.METER_HES_BINDINGS:
            page_hb = await self._ops_store.list_meter_hes_bindings(
                query=query.query,
                hes_vendor=query.hes_vendor or query.status,
                source_connection_id=query.connection_id,
                limit=safe_limit,
                offset=safe_offset,
            )
            return Result.ok(
                ListDataEntityRecordsResultDto(
                    spec=spec,
                    total_count=page_hb.total_count,
                    limit=safe_limit,
                    offset=safe_offset,
                    pii_masked=False,
                    rows=tuple(_serialize_hes_binding(item) for item in page_hb.items),
                )
            )
        if spec.entity_key is DataExplorerEntityKey.GRID_TOPOLOGY:
            page_gt = await self._ops_store.list_grid_topology(
                query=query.query,
                source_connection_id=query.connection_id,
                limit=safe_limit,
                offset=safe_offset,
            )
            return Result.ok(
                ListDataEntityRecordsResultDto(
                    spec=spec,
                    total_count=page_gt.total_count,
                    limit=safe_limit,
                    offset=safe_offset,
                    pii_masked=False,
                    rows=tuple(_serialize_grid_topology(item) for item in page_gt.items),
                )
            )
        if spec.entity_key is DataExplorerEntityKey.SERVICE_ORDERS:
            page_so = await self._ops_store.list_service_orders(
                query=query.query,
                status=query.status,
                source_connection_id=query.connection_id,
                limit=safe_limit,
                offset=safe_offset,
            )
            return Result.ok(
                ListDataEntityRecordsResultDto(
                    spec=spec,
                    total_count=page_so.total_count,
                    limit=safe_limit,
                    offset=safe_offset,
                    pii_masked=False,
                    rows=tuple(_serialize_service_order(item) for item in page_so.items),
                )
            )
        if spec.entity_key is DataExplorerEntityKey.WORK_ORDERS:
            page_wo = await self._ops_store.list_work_orders(
                query=query.query,
                status=query.status,
                source_connection_id=query.connection_id,
                limit=safe_limit,
                offset=safe_offset,
            )
            return Result.ok(
                ListDataEntityRecordsResultDto(
                    spec=spec,
                    total_count=page_wo.total_count,
                    limit=safe_limit,
                    offset=safe_offset,
                    pii_masked=False,
                    rows=tuple(_serialize_work_order(item) for item in page_wo.items),
                )
            )
        if spec.entity_key is DataExplorerEntityKey.METER_EVENTS:
            page_mev = await self._ops_store.list_meter_events(
                query=query.query,
                event_category=query.event_category,
                severity=query.severity,
                status=query.status,
                hes_vendor=query.hes_vendor,
                limit=safe_limit,
                offset=safe_offset,
            )
            return Result.ok(
                ListDataEntityRecordsResultDto(
                    spec=spec,
                    total_count=page_mev.total_count,
                    limit=safe_limit,
                    offset=safe_offset,
                    pii_masked=False,
                    rows=tuple(_serialize_meter_event(item) for item in page_mev.items),
                )
            )
        if spec.entity_key is DataExplorerEntityKey.DEVICE_COMMANDS:
            page_cmd = await self._ops_store.list_device_commands(
                query=query.query,
                status=query.status,
                hes_vendor=query.hes_vendor,
                batch_id=query.batch_id,
                limit=safe_limit,
                offset=safe_offset,
            )
            cmd_pii_masked = query.visibility_mode is not PiiVisibilityMode.UNMASKED
            if not cmd_pii_masked and page_cmd.items:
                if operator is None:
                    return Result.fail(
                        AuthorizationError(
                            code="PII_AUDIT_OPERATOR_REQUIRED",
                            message="Authenticated operator context is required for unmasked PII access.",
                            remediation_hint="Pass AuthenticatedOperator when requesting UNMASKED PII.",
                        )
                    )
                cmd_meta = operator.audit_context_metadata()
                cmd_meta["entity_key"] = spec.entity_key.value
                cmd_meta["access_mode"] = "list"
                cmd_meta["row_count"] = str(len(page_cmd.items))
                cmd_audit_res = await self._ops_store.append_audit_log(
                    OperatorAuditEntry.create(
                        actor_subject=operator.subject,
                        action=PlatformAuditAction.PII_RECORD_VIEW.value,
                        resource_type=f"data:{spec.entity_key.value}",
                        resource_id=f"list:{safe_offset}:{safe_limit}",
                        reason=(
                            f"Operator listed {len(page_cmd.items)} unmasked "
                            f"{spec.entity_key.value} records."
                        ),
                        metadata=cmd_meta,
                    )
                )
                if cmd_audit_res.is_err:
                    return Result.fail(cmd_audit_res.unwrap_err())
            return Result.ok(
                ListDataEntityRecordsResultDto(
                    spec=spec,
                    total_count=page_cmd.total_count,
                    limit=safe_limit,
                    offset=safe_offset,
                    pii_masked=cmd_pii_masked,
                    rows=tuple(
                        _serialize_device_command(item, visibility_mode=query.visibility_mode)
                        for item in page_cmd.items
                    ),
                )
            )

        # Lakehouse Silver Parquet: interval_readings
        if self._silver_query is None:
            return Result.ok(
                ListDataEntityRecordsResultDto(
                    spec=spec,
                    total_count=0,
                    limit=safe_limit,
                    offset=safe_offset,
                    pii_masked=False,
                    rows=(),
                )
            )
        requested_vendor = (
            query.hes_vendor.strip().lower()
            if query.hes_vendor and query.hes_vendor.strip()
            else None
        )
        clean_conn_id = (
            query.connection_id.strip()
            if query.connection_id and query.connection_id.strip()
            else None
        )
        resolved_vendor = requested_vendor
        if clean_conn_id is not None:
            if self._connections is None:
                return Result.ok(
                    ListDataEntityRecordsResultDto(
                        spec=spec,
                        total_count=0,
                        limit=safe_limit,
                        offset=safe_offset,
                        pii_masked=False,
                        rows=(),
                    )
                )
            conn = await self._connections.get_by_id(clean_conn_id)
            if conn is None:
                return Result.ok(
                    ListDataEntityRecordsResultDto(
                        spec=spec,
                        total_count=0,
                        limit=safe_limit,
                        offset=safe_offset,
                        pii_masked=False,
                        rows=(),
                    )
                )
            conn_vendor = conn.vendor.strip().lower()
            if (
                conn.category == ConnectionCategory.HES
                and requested_vendor is not None
                and requested_vendor != conn_vendor
            ):
                return Result.ok(
                    ListDataEntityRecordsResultDto(
                        spec=spec,
                        total_count=0,
                        limit=safe_limit,
                        offset=safe_offset,
                        pii_masked=False,
                        rows=(),
                    )
                )
        silver_batches = await self._ops_store.list_silver_batches(
            hes_vendor=resolved_vendor,
            batch_id=query.batch_id.strip() if query.batch_id and query.batch_id.strip() else None,
            source_connection_id=clean_conn_id,
            limit=500,
            offset=0,
        )
        silver_uris = tuple(b.silver_uri for b in silver_batches.items if b.silver_uri)

        if not silver_uris:
            return Result.ok(
                ListDataEntityRecordsResultDto(
                    spec=spec,
                    total_count=0,
                    limit=safe_limit,
                    offset=safe_offset,
                    pii_masked=False,
                    rows=(),
                )
            )
        silver_res = await self._silver_query.query_silver_page(
            silver_uris,
            SilverQueryFilter(
                meter_serial=query.query.strip() if query.query and query.query.strip() else None,
                obis_code=query.obis_code.strip()
                if query.obis_code and query.obis_code.strip()
                else None,
                source_batch_id=query.batch_id.strip()
                if query.batch_id and query.batch_id.strip()
                else None,
                limit=safe_limit,
                offset=safe_offset,
            ),
        )
        if silver_res.is_err:
            return Result.fail(silver_res.unwrap_err())
        silver_page = silver_res.unwrap()
        raw_rows = silver_page.table.to_pylist()
        serialized_rows: list[DataRecordRowDto] = []
        for idx, raw_row in enumerate(raw_rows):
            pairs: list[tuple[str, JsonValue]] = []
            for col in spec.columns:
                val = raw_row.get(col.key)
                if col.key == "value" and isinstance(val, Decimal):
                    pairs.append((col.key, float(val)))
                else:
                    pairs.append((col.key, _to_json_scalar(val)))
            row_discriminator = (
                raw_row.get("raw_byte_offset")
                if raw_row.get("raw_byte_offset") is not None
                else _to_json_scalar(raw_row.get("measured_at_utc"))
            )
            pairs.append(
                (
                    "id",
                    f"{raw_row.get('source_batch_id', 'bat')}:{raw_row.get('meter_serial', 'mtr')}:{row_discriminator}:{raw_row.get('obis_code', idx)}",
                )
            )
            serialized_rows.append(
                DataRecordRowDto(fields=tuple(DataRecordFieldDto(key=k, value=v) for k, v in pairs))
            )
        return Result.ok(
            ListDataEntityRecordsResultDto(
                spec=spec,
                total_count=silver_page.total_count,
                limit=safe_limit,
                offset=safe_offset,
                pii_masked=False,
                rows=tuple(serialized_rows),
            )
        )


def _serialize_detail_record(
    spec: CanonicalEntitySpec,
    snapshot: RecordDetailSnapshot,
    *,
    visibility_mode: PiiVisibilityMode,
) -> DataRecordRowDto:
    if spec.entity_key is DataExplorerEntityKey.CONSUMERS and snapshot.consumer is not None:
        return _serialize_consumer(snapshot.consumer, visibility_mode=visibility_mode)
    if spec.entity_key is DataExplorerEntityKey.PREMISES and snapshot.premise is not None:
        return _serialize_premise(snapshot.premise, visibility_mode=visibility_mode)
    if (
        spec.entity_key is DataExplorerEntityKey.SERVICE_POINTS
        and snapshot.service_point is not None
    ):
        return _serialize_service_point(snapshot.service_point)
    if spec.entity_key is DataExplorerEntityKey.METER_ASSETS and snapshot.meter_asset is not None:
        return _serialize_meter_asset(snapshot.meter_asset)
    if (
        spec.entity_key is DataExplorerEntityKey.METER_HES_BINDINGS
        and snapshot.hes_binding is not None
    ):
        return _serialize_hes_binding(snapshot.hes_binding)
    if (
        spec.entity_key is DataExplorerEntityKey.GRID_TOPOLOGY
        and snapshot.grid_topology is not None
    ):
        return _serialize_grid_topology(snapshot.grid_topology)
    if (
        spec.entity_key is DataExplorerEntityKey.SERVICE_ORDERS
        and snapshot.service_order is not None
    ):
        return _serialize_service_order(snapshot.service_order)
    if spec.entity_key is DataExplorerEntityKey.WORK_ORDERS and snapshot.work_order is not None:
        return _serialize_work_order(snapshot.work_order)
    if spec.entity_key is DataExplorerEntityKey.METER_EVENTS and snapshot.meter_event is not None:
        return _serialize_meter_event(snapshot.meter_event)
    if (
        spec.entity_key is DataExplorerEntityKey.DEVICE_COMMANDS
        and snapshot.device_command is not None
    ):
        return _serialize_device_command(
            snapshot.device_command,
            visibility_mode=visibility_mode,
        )
    return DataRecordRowDto(fields=())


def _snapshot_source_connection_id(
    spec: CanonicalEntitySpec,
    snapshot: RecordDetailSnapshot,
) -> str | None:
    """Return the originating source_connection_id for a record detail snapshot."""
    if spec.entity_key is DataExplorerEntityKey.CONSUMERS and snapshot.consumer is not None:
        return snapshot.consumer.source_connection_id
    if spec.entity_key is DataExplorerEntityKey.PREMISES and snapshot.premise is not None:
        return snapshot.premise.source_connection_id
    if (
        spec.entity_key is DataExplorerEntityKey.SERVICE_POINTS
        and snapshot.service_point is not None
    ):
        return snapshot.service_point.source_connection_id
    if spec.entity_key is DataExplorerEntityKey.METER_ASSETS and snapshot.meter_asset is not None:
        return snapshot.meter_asset.source_connection_id
    if (
        spec.entity_key is DataExplorerEntityKey.METER_HES_BINDINGS
        and snapshot.hes_binding is not None
    ):
        return snapshot.hes_binding.source_connection_id
    if (
        spec.entity_key is DataExplorerEntityKey.GRID_TOPOLOGY
        and snapshot.grid_topology is not None
    ):
        return snapshot.grid_topology.source_connection_id
    if (
        spec.entity_key is DataExplorerEntityKey.SERVICE_ORDERS
        and snapshot.service_order is not None
    ):
        return snapshot.service_order.source_connection_id
    if spec.entity_key is DataExplorerEntityKey.WORK_ORDERS and snapshot.work_order is not None:
        return snapshot.work_order.source_connection_id
    return None


class GetDataEntityRecordDetailUseCase:
    """Fetch a single canonical record, apply server-side PII masking, and audit unmasked PII views."""

    def __init__(self, *, ops_store: OpsStorePort) -> None:
        self._ops_store = ops_store

    async def execute(
        self,
        query: GetDataEntityRecordDetailQuery,
        *,
        operator: AuthenticatedOperator | None = None,
    ) -> Result[DataEntityRecordDetailDto, DomainError]:
        spec = resolve_entity_spec(query.entity_key)
        if spec is None or spec.storage_tier is EntityStorageTier.LAKEHOUSE_PARQUET:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_ENTITY",
                    message=f"Record detail inspection is not supported for '{query.entity_key}'.",
                    remediation_hint="Provide a PostgreSQL canonical entity key.",
                )
            )
        clean_id = query.record_id.strip()
        if not clean_id:
            return Result.fail(
                ValidationError(
                    code="VALIDATION_ERROR",
                    message="record_id must be non-empty.",
                    remediation_hint="Provide a canonical record ID or business key.",
                )
            )
        snapshot = await self._ops_store.get_record_detail_snapshot(
            entity_type=spec.entity_key.value,
            record_id=clean_id,
        )
        expected_conn = (
            query.expected_connection_id.strip()
            if query.expected_connection_id and query.expected_connection_id.strip()
            else None
        )
        if snapshot is None or (
            expected_conn is not None
            and _snapshot_source_connection_id(spec, snapshot) != expected_conn
        ):
            return Result.fail(
                NotFoundError(
                    code="RECORD_NOT_FOUND",
                    message=f"{spec.label} record '{clean_id}' was not found.",
                    remediation_hint="Verify the entity_key and record_id.",
                )
            )
        pii_masked = spec.pii_protected and query.visibility_mode is not PiiVisibilityMode.UNMASKED
        data = _serialize_detail_record(
            spec,
            snapshot,
            visibility_mode=query.visibility_mode,
        )
        if spec.pii_protected and query.visibility_mode is PiiVisibilityMode.UNMASKED:
            if operator is None:
                return Result.fail(
                    AuthorizationError(
                        code="PII_AUDIT_OPERATOR_REQUIRED",
                        message="Authenticated operator context is required for unmasked PII access.",
                        remediation_hint="Pass AuthenticatedOperator when requesting UNMASKED PII.",
                    )
                )
            meta = operator.audit_context_metadata()
            meta["entity_key"] = spec.entity_key.value
            meta["access_mode"] = "detail"
            if expected_conn is not None:
                meta["connection_id"] = expected_conn
            audit_res = await self._ops_store.append_audit_log(
                OperatorAuditEntry.create(
                    actor_subject=operator.subject,
                    action=PlatformAuditAction.PII_RECORD_VIEW.value,
                    resource_type=f"data:{spec.entity_key.value}",
                    resource_id=snapshot.record_id,
                    reason=(
                        f"Operator viewed unmasked {spec.entity_key.value} record "
                        f"'{snapshot.record_id}'."
                    ),
                    metadata=meta,
                )
            )
            if audit_res.is_err:
                return Result.fail(audit_res.unwrap_err())

        return Result.ok(
            DataEntityRecordDetailDto(
                spec=spec,
                record_id=snapshot.record_id,
                pii_masked=pii_masked,
                data=data,
                lineage=DataEntityRecordLineageDto(
                    consumer=snapshot.consumer,
                    premise=snapshot.premise,
                    service_point=snapshot.service_point,
                    meter_asset=snapshot.meter_asset,
                    hes_binding=snapshot.hes_binding,
                    grid_topology=snapshot.grid_topology,
                    meter_event=snapshot.meter_event,
                    device_command=snapshot.device_command,
                    raw_event=snapshot.raw_event,
                    batches=snapshot.batches,
                    deliveries=snapshot.deliveries,
                    gem_entries=snapshot.gem_entries,
                    traces=snapshot.traces,
                    workflow_id=snapshot.workflow_id,
                ),
            )
        )


async def resolve_connection_entity_target(
    *,
    connection_repo: ConnectionRepositoryPort | None,
    connection_id: str,
    entity_id: str,
) -> Result[tuple[str, CanonicalEntitySpec], DomainError]:
    """Validate (connection_id, entity_id) ownership and map it to its CanonicalEntitySpec."""
    if connection_repo is None:
        return Result.fail(
            TransientError(
                code="STORE_UNAVAILABLE",
                message="Connections repository is unavailable.",
                remediation_hint="Retry once database dependencies are healthy.",
            )
        )
    conn = await connection_repo.get_by_id(connection_id)
    if conn is None:
        return Result.fail(
            NotFoundError(
                code="CONNECTION_NOT_FOUND",
                message=f"Connection '{connection_id}' was not found.",
                remediation_hint="Verify connection_id.",
            )
        )
    entity = await connection_repo.get_entity_by_id(entity_id)
    if entity is None or entity.connection_id != conn.id:
        return Result.fail(
            NotFoundError(
                code="CONNECTION_ENTITY_NOT_FOUND",
                message=(f"Entity '{entity_id}' was not found on connection '{connection_id}'."),
                remediation_hint="Verify connection_id and entity_id.",
            )
        )
    spec = resolve_entity_spec_for_canonical_type(entity.canonical_entity_type)
    if spec is None:
        return Result.fail(
            ValidationError(
                code="UNSUPPORTED_ENTITY",
                message=(
                    f"Canonical entity type '{entity.canonical_entity_type}' is not "
                    "supported for record inspection."
                ),
                remediation_hint="Use /api/v1/data/entities to inspect supported canonical types.",
            )
        )
    return Result.ok((conn.id, spec))


class ListConnectionEntityRecordsUseCase:
    """List canonical records scoped to a single subscribed connection entity via SSOT query."""

    def __init__(
        self,
        *,
        ops_store: OpsStorePort,
        silver_query: SilverReadingsQueryPort | None = None,
        connection_repo: ConnectionRepositoryPort | None = None,
    ) -> None:
        self._ops_store = ops_store
        self._silver_query = silver_query
        self._connections = connection_repo

    async def execute(
        self,
        query: ListConnectionEntityRecordsQuery,
        *,
        operator: AuthenticatedOperator | None = None,
        resolved_target: tuple[str, CanonicalEntitySpec] | None = None,
    ) -> Result[ListDataEntityRecordsResultDto, DomainError]:
        if resolved_target is not None:
            conn_id, spec = resolved_target
        else:
            target_res = await resolve_connection_entity_target(
                connection_repo=self._connections,
                connection_id=query.connection_id,
                entity_id=query.entity_id,
            )
            if target_res.is_err:
                return Result.fail(target_res.unwrap_err())
            conn_id, spec = target_res.unwrap()
        return await ListDataEntityRecordsUseCase(
            ops_store=self._ops_store,
            silver_query=self._silver_query,
            connection_repo=self._connections,
        ).execute(
            ListDataEntityRecordsQuery(
                entity_key=spec.entity_key,
                query=query.query,
                connection_id=conn_id,
                status=query.status,
                hes_vendor=query.hes_vendor,
                batch_id=query.batch_id,
                obis_code=query.obis_code,
                limit=query.limit,
                offset=query.offset,
                visibility_mode=query.visibility_mode,
            ),
            operator=operator,
        )


class GetConnectionEntityRecordDetailUseCase:
    """Inspect a single record owned by a subscribed connection entity via SSOT detail query."""

    def __init__(
        self,
        *,
        ops_store: OpsStorePort,
        connection_repo: ConnectionRepositoryPort | None = None,
    ) -> None:
        self._ops_store = ops_store
        self._connections = connection_repo

    async def execute(
        self,
        query: GetConnectionEntityRecordDetailQuery,
        *,
        operator: AuthenticatedOperator | None = None,
        resolved_target: tuple[str, CanonicalEntitySpec] | None = None,
    ) -> Result[DataEntityRecordDetailDto, DomainError]:
        if resolved_target is not None:
            conn_id, spec = resolved_target
        else:
            target_res = await resolve_connection_entity_target(
                connection_repo=self._connections,
                connection_id=query.connection_id,
                entity_id=query.entity_id,
            )
            if target_res.is_err:
                return Result.fail(target_res.unwrap_err())
            conn_id, spec = target_res.unwrap()
        return await GetDataEntityRecordDetailUseCase(
            ops_store=self._ops_store,
        ).execute(
            GetDataEntityRecordDetailQuery(
                entity_key=spec.entity_key,
                record_id=query.record_id,
                expected_connection_id=conn_id,
                visibility_mode=query.visibility_mode,
            ),
            operator=operator,
        )


class GetOrphanQualityReportUseCase:
    """Compute cross-entity business-key referential integrity metrics without DB FKs."""

    def __init__(self, *, ops_store: OpsStorePort) -> None:
        self._ops_store = ops_store

    async def execute(self) -> Result[OrphanQualityReportDto, DomainError]:
        checks = await self._ops_store.get_orphan_quality_checks()
        return Result.ok(
            OrphanQualityReportDto(
                total_orphan_count=sum(item.orphan_count for item in checks),
                checks=checks,
            )
        )


__all__ = [
    "NON_PII_LINEAGE_PAYLOAD_ENTITIES",
    "CanonicalEntitySpec",
    "ColumnDataType",
    "DataEntityRecordDetailDto",
    "DataEntityRecordLineageDto",
    "EntityCatalogEntryDto",
    "EntityColumnSpec",
    "EntityStorageTier",
    "GetConnectionEntityRecordDetailQuery",
    "GetConnectionEntityRecordDetailUseCase",
    "GetDataEntityRecordDetailQuery",
    "GetDataEntityRecordDetailUseCase",
    "GetOrphanQualityReportUseCase",
    "ListConnectionEntityRecordsQuery",
    "ListConnectionEntityRecordsUseCase",
    "ListDataEntitiesUseCase",
    "ListDataEntityRecordsQuery",
    "ListDataEntityRecordsResultDto",
    "ListDataEntityRecordsUseCase",
    "OrphanQualityReportDto",
    "resolve_connection_entity_target",
    "resolve_entity_spec",
    "resolve_entity_spec_for_canonical_type",
]
