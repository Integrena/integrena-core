"""Declarative connector manifests for AMI Head-End Systems (HES)."""

from __future__ import annotations

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectorCatalogItemDto,
    DiscoveredEntitySchema,
)
from energy_api_plugin.manifests._schemas import (
    INTERVAL_READINGS_SCHEMA,
    METER_HES_BINDING_SCHEMA,
)
from energy_canonical import ConnectionCategory

_HES_ENTITIES: tuple[DiscoveredEntitySchema, ...] = (
    METER_HES_BINDING_SCHEMA,
    INTERVAL_READINGS_SCHEMA,
)

LANDIS_GYR_MANIFEST = ConnectorCatalogItemDto(
    vendor="landis_gyr",
    name="Landis+Gyr Command Center HES",
    category=ConnectionCategory.HES,
    protocol=ConnectionProtocol.REST,
    description="Smart-meter interval extracts, on-demand reads, and remote connect/disconnect.",
    default_auth_type=ConnectionAuthType.MTLS,
    sample_endpoint_url="https://landis-gyr.utility.internal/api",
    vendor_aliases=("hes",),
    fallback_entities=_HES_ENTITIES,
)

ITRON_MANIFEST = ConnectorCatalogItemDto(
    vendor="itron",
    name="Itron OpenWay Collection Engine",
    category=ConnectionCategory.HES,
    protocol=ConnectionProtocol.SOAP,
    description="MultiSpeak SOAP 1.1/1.2 collection engine for AMI intervals and outage pings.",
    default_auth_type=ConnectionAuthType.MTLS,
    sample_endpoint_url="https://itron-openway.utility.internal/soap",
    fallback_entities=_HES_ENTITIES,
)

ZONOS_MANIFEST = ConnectorCatalogItemDto(
    vendor="zonos",
    name="Zonos AMI Head-End System",
    category=ConnectionCategory.HES,
    protocol=ConnectionProtocol.REST,
    description="High-throughput REST HES for urban AMI meter fleets and outage telemetry.",
    default_auth_type=ConnectionAuthType.OAUTH2_CC,
    sample_endpoint_url="https://zonos.utility.internal/api",
    fallback_entities=_HES_ENTITIES,
)

SIEMENS_MANIFEST = ConnectorCatalogItemDto(
    vendor="siemens",
    name="Siemens EnergyIP HES",
    category=ConnectionCategory.HES,
    protocol=ConnectionProtocol.REST,
    description="Enterprise smart-grid HES for commercial & industrial interval metering.",
    default_auth_type=ConnectionAuthType.OAUTH2_CC,
    sample_endpoint_url="https://energyip.utility.internal/api",
    fallback_entities=_HES_ENTITIES,
)

SENSUS_MANIFEST = ConnectorCatalogItemDto(
    vendor="sensus",
    name="Sensus FlexNet HES",
    category=ConnectionCategory.HES,
    protocol=ConnectionProtocol.REST,
    description="Two-way RF AMI collection engine for electric, water, and gas endpoints.",
    default_auth_type=ConnectionAuthType.MTLS,
    sample_endpoint_url="https://flexnet.utility.internal/api",
    fallback_entities=_HES_ENTITIES,
)

HES_CONNECTOR_MANIFESTS: tuple[ConnectorCatalogItemDto, ...] = (
    LANDIS_GYR_MANIFEST,
    ITRON_MANIFEST,
    ZONOS_MANIFEST,
    SIEMENS_MANIFEST,
    SENSUS_MANIFEST,
)
