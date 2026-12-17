"""Declarative Canonical Data Explorer entity schema specifications."""

from __future__ import annotations

from energy_api_plugin.application.data_explorer.dtos import (
    CanonicalEntitySpec,
    ColumnDataType,
    EntityColumnSpec,
    EntityStorageTier,
)
from energy_api_plugin.ports import DataExplorerEntityKey
from energy_canonical import CanonicalSyncEntityType

CONSUMERS_SPEC = CanonicalEntitySpec(
    entity_key=DataExplorerEntityKey.CONSUMERS,
    label="Consumers",
    canonical_entity_type=CanonicalSyncEntityType.CONSUMER,
    primary_key="account_number",
    storage_tier=EntityStorageTier.POSTGRES,
    pii_protected=True,
    columns=(
        EntityColumnSpec("account_number", "Account Number", ColumnDataType.STRING, primary=True),
        EntityColumnSpec("full_name", "Customer Name", ColumnDataType.STRING, pii=True),
        EntityColumnSpec("consumer_type", "Type", ColumnDataType.ENUM),
        EntityColumnSpec("email", "Email", ColumnDataType.STRING, pii=True),
        EntityColumnSpec("phone", "Phone", ColumnDataType.STRING, pii=True),
        EntityColumnSpec("billing_cycle", "Billing Cycle", ColumnDataType.STRING),
        EntityColumnSpec("lifecycle_status", "Lifecycle Status", ColumnDataType.BADGE),
        EntityColumnSpec("updated_at_utc", "Updated At", ColumnDataType.TIMESTAMP),
    ),
)

PREMISES_SPEC = CanonicalEntitySpec(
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
)

SERVICE_POINTS_SPEC = CanonicalEntitySpec(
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
)

METER_ASSETS_SPEC = CanonicalEntitySpec(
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
)

METER_HES_BINDINGS_SPEC = CanonicalEntitySpec(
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
)

GRID_TOPOLOGY_SPEC = CanonicalEntitySpec(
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
)

SERVICE_ORDERS_SPEC = CanonicalEntitySpec(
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
)

WORK_ORDERS_SPEC = CanonicalEntitySpec(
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
)

METER_EVENTS_SPEC = CanonicalEntitySpec(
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
)

DEVICE_COMMANDS_SPEC = CanonicalEntitySpec(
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
)

INTERVAL_READINGS_SPEC = CanonicalEntitySpec(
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
)
