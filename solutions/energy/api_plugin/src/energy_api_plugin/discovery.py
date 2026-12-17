"""Energy-vertical EntityDiscoveryCatalogPort implementation injected via Energy plugins."""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

from connections.discovery import (
    DiscoveredEntityField,
    DiscoveredEntitySchema,
    EntityDiscoveryCatalogPort,
)
from energy_canonical import CanonicalSyncEntityType

_CANONICAL_ENTITY_TYPES: frozenset[str] = frozenset(
    member.value for member in CanonicalSyncEntityType
)

_CONSUMER_SCHEMA = DiscoveredEntitySchema(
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
_PREMISE_SCHEMA = DiscoveredEntitySchema(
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
_SERVICE_POINT_SCHEMA = DiscoveredEntitySchema(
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
_METER_SCHEMA = DiscoveredEntitySchema(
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
_HES_BINDING_SCHEMA = DiscoveredEntitySchema(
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
_TOPOLOGY_SCHEMA = DiscoveredEntitySchema(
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
_SERVICE_ORDER_SCHEMA = DiscoveredEntitySchema(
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
_WORK_ORDER_SCHEMA = DiscoveredEntitySchema(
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
_READINGS_SCHEMA = DiscoveredEntitySchema(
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

_ERP_FALLBACK: tuple[DiscoveredEntitySchema, ...] = (
    _CONSUMER_SCHEMA,
    _PREMISE_SCHEMA,
    _SERVICE_POINT_SCHEMA,
    _METER_SCHEMA,
    _SERVICE_ORDER_SCHEMA,
    _WORK_ORDER_SCHEMA,
)
_GIS_FALLBACK: tuple[DiscoveredEntitySchema, ...] = (_TOPOLOGY_SCHEMA, _PREMISE_SCHEMA)
_HES_FALLBACK: tuple[DiscoveredEntitySchema, ...] = (_HES_BINDING_SCHEMA, _READINGS_SCHEMA)
_MDM_FALLBACK: tuple[DiscoveredEntitySchema, ...] = (_READINGS_SCHEMA,)
_OMS_FALLBACK: tuple[DiscoveredEntitySchema, ...] = (_WORK_ORDER_SCHEMA, _SERVICE_ORDER_SCHEMA)

_ENERGY_VENDOR_FALLBACKS: Mapping[str, tuple[DiscoveredEntitySchema, ...]] = MappingProxyType(
    {
        "sap_isu": _ERP_FALLBACK,
        "sap": _ERP_FALLBACK,
        "erp": _ERP_FALLBACK,
        "oracle_ccb": _ERP_FALLBACK,
        "esri_gis": _GIS_FALLBACK,
        "gis": _GIS_FALLBACK,
        "landis_gyr": _HES_FALLBACK,
        "itron": _HES_FALLBACK,
        "siemens": _HES_FALLBACK,
        "zonos": _HES_FALLBACK,
        "sensus": _HES_FALLBACK,
        "hes": _HES_FALLBACK,
        "oracle_mdm": _MDM_FALLBACK,
        "itron_ee": _MDM_FALLBACK,
        "mdm": _MDM_FALLBACK,
        "oms": _OMS_FALLBACK,
        "utility_oms": _OMS_FALLBACK,
        "ibm_maximo": _OMS_FALLBACK,
        "eam": _OMS_FALLBACK,
    }
)


class EnergyDiscoveryCatalog(EntityDiscoveryCatalogPort):
    """Energy-vertical canonical type normalizer & SOAP/legacy vendor fallback catalog."""

    def normalize_canonical_entity_type(self, raw_type: str) -> str | None:
        candidate = raw_type.strip().upper()
        return candidate if candidate in _CANONICAL_ENTITY_TYPES else None

    def fallback_entities_for_vendor(self, vendor: str) -> tuple[DiscoveredEntitySchema, ...]:
        return _ENERGY_VENDOR_FALLBACKS.get(vendor.strip().lower(), ())


__all__ = ["EnergyDiscoveryCatalog"]
