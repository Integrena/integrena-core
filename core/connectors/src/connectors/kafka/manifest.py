"""Manifest for the Apache Kafka / Redpanda streaming broker connector."""

from __future__ import annotations

from connections.domain import (
    ConnectionAuthType,
    ConnectionProtocol,
    PlatformConnectionCategory,
)
from connections.manifests import ConnectorCatalogItemDto
from connectors.contracts import ConnectorManifest, DiscoveryStrategy
from seedwork import CallableRef

MANIFEST = ConnectorManifest(
    catalog_item=ConnectorCatalogItemDto(
        vendor="kafka",
        name="Apache Kafka / Redpanda",
        category=PlatformConnectionCategory.MESSAGING,
        protocol=ConnectionProtocol.KAFKA,
        description=(
            "Distributed event streaming broker for high-throughput telemetry and async command buses."
        ),
        default_auth_type=ConnectionAuthType.NONE,
        supports_discovery=False,
        supports_webhooks=False,
        sample_endpoint_url="redpanda:9092",
    ),
    discovery_strategy=DiscoveryStrategy.NONE,
    supports_egress_queue=True,
    client_factory_ref=CallableRef("connectors.kafka.client", "build_client"),
)

__all__ = ["MANIFEST"]
