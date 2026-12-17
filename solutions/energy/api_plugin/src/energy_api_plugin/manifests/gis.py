"""Declarative connector manifests for Utility GIS & Electrical Network Topology."""

from __future__ import annotations

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectorCatalogItemDto,
    DiscoveredEntitySchema,
)
from energy_api_plugin.manifests._schemas import GRID_TOPOLOGY_SCHEMA, PREMISE_SCHEMA
from energy_canonical import ConnectionCategory

_GIS_ENTITIES: tuple[DiscoveredEntitySchema, ...] = (
    GRID_TOPOLOGY_SCHEMA,
    PREMISE_SCHEMA,
)

ESRI_GIS_MANIFEST = ConnectorCatalogItemDto(
    vendor="esri_gis",
    name="Esri ArcGIS Utility Network",
    category=ConnectionCategory.GIS,
    protocol=ConnectionProtocol.REST,
    description="Substation, feeder, transformer electrical connectivity and premise directory.",
    default_auth_type=ConnectionAuthType.OAUTH2_CC,
    sample_endpoint_url="https://esri-gis.utility.internal/api",
    vendor_aliases=("gis",),
    fallback_entities=_GIS_ENTITIES,
)

GIS_CONNECTOR_MANIFESTS: tuple[ConnectorCatalogItemDto, ...] = (ESRI_GIS_MANIFEST,)
