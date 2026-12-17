"""Reusable Energy canonical entity schemas declared by Energy connector manifests."""

from __future__ import annotations

from connections import DiscoveredEntityField, DiscoveredEntitySchema
from energy_canonical import CanonicalSyncEntityType

CONSUMER_SCHEMA = DiscoveredEntitySchema(
    name="Consumers",
    canonical_entity_type=CanonicalSyncEntityType.CONSUMER.value,
    primary_key="account_number",
    description="Authoritative customer and billing account master directory.",
    fields=(
        DiscoveredEntityField("account_number", "string", False),
        DiscoveredEntityField("full_name", "string", False),
        DiscoveredEntityField("consumer_type", "string", False),
        DiscoveredEntityField("email", "string", True),
        DiscoveredEntityField("phone", "string", True),
        DiscoveredEntityField("billing_cycle", "string", True),
        DiscoveredEntityField("lifecycle_status", "string", False),
    ),
)

PREMISE_SCHEMA = DiscoveredEntitySchema(
    name="Premises",
    canonical_entity_type=CanonicalSyncEntityType.PREMISE.value,
    primary_key="premise_code",
    description="Physical service premises and geographic location directory.",
    fields=(
        DiscoveredEntityField("premise_code", "string", False),
        DiscoveredEntityField("street_address", "string", True),
        DiscoveredEntityField("city", "string", True),
        DiscoveredEntityField("state_region", "string", True),
        DiscoveredEntityField("postal_code", "string", True),
        DiscoveredEntityField("premise_type", "string", True),
    ),
)

SERVICE_POINT_SCHEMA = DiscoveredEntitySchema(
    name="ServicePoints",
    canonical_entity_type=CanonicalSyncEntityType.SERVICE_POINT.value,
    primary_key="service_point_code",
    description="Physical utility delivery points linking Premises and Consumer accounts.",
    fields=(
        DiscoveredEntityField("service_point_code", "string", False),
        DiscoveredEntityField("premise_code", "string", True),
        DiscoveredEntityField("account_number", "string", True),
        DiscoveredEntityField("commodity_type", "string", False),
        DiscoveredEntityField("voltage_level", "string", True),
        DiscoveredEntityField("lifecycle_status", "string", False),
    ),
)

METER_ASSET_SCHEMA = DiscoveredEntitySchema(
    name="MeterAssets",
    canonical_entity_type=CanonicalSyncEntityType.METER_ASSET.value,
    primary_key="meter_serial",
    description="Authoritative meter hardware registry (SCD Type-2) with CT/PT & timezone specs.",
    fields=(
        DiscoveredEntityField("meter_serial", "string", False),
        DiscoveredEntityField("service_point_code", "string", True),
        DiscoveredEntityField("manufacturer", "string", True),
        DiscoveredEntityField("model_code", "string", True),
        DiscoveredEntityField("iana_timezone", "string", False),
        DiscoveredEntityField("multiplier", "number", False),
        DiscoveredEntityField("lifecycle_status", "string", False),
    ),
)

METER_HES_BINDING_SCHEMA = DiscoveredEntitySchema(
    name="MeterHesBindings",
    canonical_entity_type=CanonicalSyncEntityType.METER_HES_BINDING.value,
    primary_key="meter_serial",
    description="Operational AMI Head-End System routing bindings for meter serials.",
    fields=(
        DiscoveredEntityField("meter_serial", "string", False),
        DiscoveredEntityField("hes_vendor", "string", False),
        DiscoveredEntityField("hes_endpoint_key", "string", False),
        DiscoveredEntityField("hes_device_id", "string", False),
        DiscoveredEntityField("protocol", "string", False),
    ),
)

GRID_TOPOLOGY_SCHEMA = DiscoveredEntitySchema(
    name="GridTopology",
    canonical_entity_type=CanonicalSyncEntityType.GRID_TOPOLOGY.value,
    primary_key="service_point_code",
    description="GIS electrical network connectivity (Substation -> Feeder -> Transformer).",
    fields=(
        DiscoveredEntityField("service_point_code", "string", False),
        DiscoveredEntityField("substation_id", "string", True),
        DiscoveredEntityField("feeder_id", "string", True),
        DiscoveredEntityField("transformer_id", "string", True),
        DiscoveredEntityField("phase_configuration", "string", True),
    ),
)

SERVICE_ORDER_SCHEMA = DiscoveredEntitySchema(
    name="ServiceOrders",
    canonical_entity_type=CanonicalSyncEntityType.SERVICE_ORDER.value,
    primary_key="external_order_id",
    description="CIS/ERP connect, disconnect, and meter-exchange service orders.",
    fields=(
        DiscoveredEntityField("external_order_id", "string", False),
        DiscoveredEntityField("service_point_id", "string", False),
        DiscoveredEntityField("order_type", "string", False),
        DiscoveredEntityField("status", "string", False),
        DiscoveredEntityField("meter_serial", "string", True),
        DiscoveredEntityField("premise_id", "string", True),
    ),
)

WORK_ORDER_SCHEMA = DiscoveredEntitySchema(
    name="WorkOrders",
    canonical_entity_type=CanonicalSyncEntityType.WORK_ORDER.value,
    primary_key="external_work_order_id",
    description="Field crew inspection, repair, and replacement work orders.",
    fields=(
        DiscoveredEntityField("external_work_order_id", "string", False),
        DiscoveredEntityField("service_point_id", "string", False),
        DiscoveredEntityField("work_type", "string", False),
        DiscoveredEntityField("status", "string", False),
        DiscoveredEntityField("priority", "integer", False),
        DiscoveredEntityField("meter_serial", "string", True),
        DiscoveredEntityField("assigned_crew", "string", True),
    ),
)

INTERVAL_READINGS_SCHEMA = DiscoveredEntitySchema(
    name="IntervalReadings",
    canonical_entity_type=CanonicalSyncEntityType.INTERVAL_READINGS.value,
    primary_key="meter_serial",
    description="Interval AMI meter reading stream (15-min / hourly OBIS register intervals).",
    fields=(
        DiscoveredEntityField("meter_serial", "string", False),
        DiscoveredEntityField("interval_start_utc", "datetime", False),
        DiscoveredEntityField("value", "number", False),
        DiscoveredEntityField("obis_code", "string", False),
        DiscoveredEntityField("quality_flag", "string", False),
    ),
)
