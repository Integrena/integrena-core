"""Declarative manifest for the Outage Management System (OMS) REST connector."""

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
        name="WorkOrders",
        canonical_entity_type=None,
        primary_key="external_work_order_id",
        description="Restoration and field dispatch work orders.",
        fields=(
            DiscoveredEntityField("external_work_order_id", "string", False),
            DiscoveredEntityField("work_type", "string", False),
            DiscoveredEntityField("status", "string", False),
            DiscoveredEntityField("priority", "integer", False),
        ),
    ),
    DiscoveredEntitySchema(
        name="ServiceOrders",
        canonical_entity_type=None,
        primary_key="external_order_id",
        description="Incident and restoration service orders.",
        fields=(
            DiscoveredEntityField("external_order_id", "string", False),
            DiscoveredEntityField("order_type", "string", False),
            DiscoveredEntityField("status", "string", False),
        ),
    ),
)

MANIFEST = ConnectorManifest(
    catalog_item=ConnectorCatalogItemDto(
        vendor="utility_oms",
        name="Outage Management System (OMS)",
        category="OMS",
        protocol=ConnectionProtocol.REST,
        description="Low-latency incident/outage alert ingestion and restoration dispatch.",
        default_auth_type=ConnectionAuthType.API_KEY,
        sample_endpoint_url="https://oms.enterprise.internal/api",
        vendor_aliases=("oms",),
        fallback_entities=_FALLBACK_ENTITIES,
    ),
    discovery_strategy=DiscoveryStrategy.GENERIC_REST,
    supports_egress_queue=True,
    default_max_rps=100.0,
    client_factory_ref=CallableRef("connectors.oms.client", "build_client"),
)

__all__ = ["MANIFEST"]
