"""Declarative REST manifest for Esri ArcGIS Network Topology & Geospatial Directory."""

from __future__ import annotations

from connections.domain import ConnectionAuthType, ConnectionProtocol
from connections.manifests import (
    ConnectorCatalogItemDto,
    DiscoveredEntityField,
    DiscoveredEntitySchema,
)
from connectors.contracts import (
    ConnectorManifest,
    DeclarativeHttpSpec,
    DiscoveryStrategy,
    HttpActionSpec,
    PaginationConfig,
    PaginationType,
)

_FALLBACK_ENTITIES: tuple[DiscoveredEntitySchema, ...] = (
    DiscoveredEntitySchema(
        name="NetworkTopology",
        canonical_entity_type=None,
        primary_key="node_id",
        description="Geospatial network connectivity graph and asset hierarchy.",
        fields=(
            DiscoveredEntityField("node_id", "string", False),
            DiscoveredEntityField("parent_node_id", "string", True),
            DiscoveredEntityField("segment_id", "string", True),
            DiscoveredEntityField("geometry_wkt", "string", True),
        ),
    ),
    DiscoveredEntitySchema(
        name="Premises",
        canonical_entity_type=None,
        primary_key="premise_code",
        description="Geocoded physical location directory.",
        fields=(
            DiscoveredEntityField("premise_code", "string", False),
            DiscoveredEntityField("street_address", "string", True),
            DiscoveredEntityField("latitude", "number", True),
            DiscoveredEntityField("longitude", "number", True),
        ),
    ),
)

MANIFEST = ConnectorManifest(
    catalog_item=ConnectorCatalogItemDto(
        vendor="esri_gis",
        name="Esri ArcGIS Network",
        category="GIS",
        protocol=ConnectionProtocol.REST,
        description="Geospatial network connectivity, asset topology, and location directory.",
        default_auth_type=ConnectionAuthType.OAUTH2_CC,
        sample_endpoint_url="https://esri-gis.enterprise.internal/api",
        vendor_aliases=("esri", "gis"),
        fallback_entities=_FALLBACK_ENTITIES,
    ),
    discovery_strategy=DiscoveryStrategy.GENERIC_REST,
    supports_egress_queue=False,
    default_max_rps=20.0,
    declarative_http=DeclarativeHttpSpec(
        check_action=HttpActionSpec(path="/health", method="GET"),
        streams={
            "NetworkTopology": HttpActionSpec(
                path="/v1/topology/features",
                pagination=PaginationConfig(
                    pagination_type=PaginationType.OFFSET,
                    page_size=500,
                    offset_param="resultOffset",
                    limit_param="resultRecordCount",
                ),
                response_records_path="features",
            ),
            "Premises": HttpActionSpec(
                path="/v1/premises/features",
                pagination=PaginationConfig(
                    pagination_type=PaginationType.OFFSET,
                    page_size=500,
                    offset_param="resultOffset",
                    limit_param="resultRecordCount",
                ),
                response_records_path="features",
            ),
        },
    ),
)

__all__ = ["MANIFEST"]
