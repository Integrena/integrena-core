"""Declarative manifest for Landis+Gyr Command Center HES REST connector."""

from __future__ import annotations

from connections.domain import ConnectionAuthType, ConnectionProtocol
from connections.manifests import (
    ConnectorCatalogItemDto,
    DiscoveredEntityField,
    DiscoveredEntitySchema,
)
from connectors.contracts import ConnectorManifest, DiscoveryStrategy
from seedwork import CallableRef

_FALLBACK_ENTITIES: tuple[DiscoveredEntitySchema, ...] = (
    DiscoveredEntitySchema(
        name="EndpointBindings",
        canonical_entity_type=None,
        primary_key="device_serial",
        description="Endpoint routing bindings in Landis+Gyr Command Center.",
        fields=(
            DiscoveredEntityField("device_serial", "string", False),
            DiscoveredEntityField("endpoint_id", "string", False),
            DiscoveredEntityField("protocol", "string", False),
        ),
    ),
    DiscoveredEntitySchema(
        name="IntervalReadings",
        canonical_entity_type=None,
        primary_key="device_serial",
        description="Interval telemetry exports from Landis+Gyr Command Center.",
        fields=(
            DiscoveredEntityField("device_serial", "string", False),
            DiscoveredEntityField("interval_start_utc", "datetime", False),
            DiscoveredEntityField("value", "number", False),
            DiscoveredEntityField("quality_flag", "string", False),
        ),
    ),
)

MANIFEST = ConnectorManifest(
    catalog_item=ConnectorCatalogItemDto(
        vendor="landis_gyr",
        name="Landis+Gyr Command Center HES",
        category="HES",
        protocol=ConnectionProtocol.REST,
        description="Interval extracts, on-demand reads, and remote device commands over REST/mTLS.",
        default_auth_type=ConnectionAuthType.MTLS,
        sample_endpoint_url="https://landis-gyr.enterprise.internal/api",
        vendor_aliases=("hes",),
        fallback_entities=_FALLBACK_ENTITIES,
    ),
    discovery_strategy=DiscoveryStrategy.GENERIC_REST,
    supports_egress_queue=True,
    default_max_rps=30.0,
    client_factory_ref=CallableRef("connectors.landis_gyr.client", "build_client"),
    parser_factory_ref=CallableRef("connectors.landis_gyr.parsers", "build_parser"),
)

__all__ = ["MANIFEST"]
