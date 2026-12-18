"""Declarative manifest for Zonos HES REST connector."""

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
        description="Endpoint routing bindings in Zonos HES.",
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
        description="High-throughput REST interval telemetry exports from Zonos HES.",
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
        vendor="zonos",
        name="Zonos Head-End System",
        category="HES",
        protocol=ConnectionProtocol.REST,
        description="High-throughput REST HES for fleet interval telemetry and remote commands.",
        default_auth_type=ConnectionAuthType.OAUTH2_CC,
        sample_endpoint_url="https://zonos.enterprise.internal/api",
        fallback_entities=_FALLBACK_ENTITIES,
    ),
    discovery_strategy=DiscoveryStrategy.GENERIC_REST,
    supports_egress_queue=True,
    default_max_rps=40.0,
    client_factory_ref=CallableRef("connectors.zonos.client", "build_client"),
    parser_factory_ref=CallableRef("connectors.zonos.parsers", "build_parser"),
)

__all__ = ["MANIFEST"]
