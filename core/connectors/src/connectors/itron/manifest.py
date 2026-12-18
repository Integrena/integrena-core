"""Declarative manifest for Itron OpenWay / Riva MultiSpeak SOAP HES connector."""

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
        description="Endpoint routing bindings registered in Itron OpenWay.",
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
        description="Interval register telemetry streams exported from Itron OpenWay.",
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
        vendor="itron",
        name="Itron OpenWay Collection Engine",
        category="HES",
        protocol=ConnectionProtocol.SOAP,
        description="MultiSpeak SOAP 1.1/1.2 collection engine for interval extracts and remote commands.",
        default_auth_type=ConnectionAuthType.MTLS,
        sample_endpoint_url="https://itron-openway.enterprise.internal/soap",
        fallback_entities=_FALLBACK_ENTITIES,
    ),
    discovery_strategy=DiscoveryStrategy.SOAP,
    supports_egress_queue=True,
    default_max_rps=15.0,
    client_factory_ref=CallableRef("connectors.itron.client", "build_client"),
    parser_factory_ref=CallableRef("connectors.itron.parsers", "build_parser"),
)

__all__ = ["MANIFEST"]
