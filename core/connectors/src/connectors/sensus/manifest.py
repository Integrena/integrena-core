"""Declarative manifest for Sensus FlexNet HES REST connector."""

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
        description="Endpoint routing bindings in Sensus FlexNet.",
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
        description="Two-way RF interval telemetry streams from Sensus FlexNet.",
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
        vendor="sensus",
        name="Sensus FlexNet HES",
        category="HES",
        protocol=ConnectionProtocol.REST,
        description="Two-way RF collection engine for multi-commodity endpoint telemetry and commands.",
        default_auth_type=ConnectionAuthType.MTLS,
        sample_endpoint_url="https://flexnet.enterprise.internal/api",
        fallback_entities=_FALLBACK_ENTITIES,
    ),
    discovery_strategy=DiscoveryStrategy.GENERIC_REST,
    supports_egress_queue=True,
    default_max_rps=25.0,
    client_factory_ref=CallableRef("connectors.sensus.client", "build_client"),
)

__all__ = ["MANIFEST"]
