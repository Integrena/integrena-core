"""Declarative connector manifests for Outage Management (OMS) and EAM systems."""

from __future__ import annotations

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectorCatalogItemDto,
    DiscoveredEntitySchema,
)
from energy_api_plugin.manifests._schemas import SERVICE_ORDER_SCHEMA, WORK_ORDER_SCHEMA
from energy_canonical import ConnectionCategory

_OMS_ENTITIES: tuple[DiscoveredEntitySchema, ...] = (
    WORK_ORDER_SCHEMA,
    SERVICE_ORDER_SCHEMA,
)

UTILITY_OMS_MANIFEST = ConnectorCatalogItemDto(
    vendor="utility_oms",
    name="Utility Outage Management System (OMS)",
    category=ConnectionCategory.OMS,
    protocol=ConnectionProtocol.REST,
    description="Real-time feeder/transformer outage alerts and restoration dispatch.",
    default_auth_type=ConnectionAuthType.API_KEY,
    sample_endpoint_url="https://oms.utility.internal/api",
    vendor_aliases=("oms",),
    fallback_entities=_OMS_ENTITIES,
)

IBM_MAXIMO_MANIFEST = ConnectorCatalogItemDto(
    vendor="ibm_maximo",
    name="IBM Maximo Enterprise Asset Management (EAM)",
    category=ConnectionCategory.EAM,
    protocol=ConnectionProtocol.REST,
    description="Field crew inspection, repair, and meter replacement work order orchestration.",
    default_auth_type=ConnectionAuthType.API_KEY,
    sample_endpoint_url="https://maximo.utility.internal/api",
    vendor_aliases=("eam",),
    fallback_entities=_OMS_ENTITIES,
)

OMS_CONNECTOR_MANIFESTS: tuple[ConnectorCatalogItemDto, ...] = (
    UTILITY_OMS_MANIFEST,
    IBM_MAXIMO_MANIFEST,
)
