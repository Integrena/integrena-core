"""Manifest for the passive inbound Webhook Gateway connector."""

from __future__ import annotations

from connections.domain import (
    ConnectionAuthType,
    ConnectionProtocol,
    PlatformConnectionCategory,
)
from connections.manifests import ConnectorCatalogItemDto
from connectors.contracts import ConnectorManifest, DiscoveryStrategy

MANIFEST = ConnectorManifest(
    catalog_item=ConnectorCatalogItemDto(
        vendor="webhook",
        name="Webhook Gateway",
        category=PlatformConnectionCategory.GATEWAY,
        protocol=ConnectionProtocol.WEBHOOK,
        description=(
            "Passive inbound HTTP ingress gateway receiving multiplexed data pushes "
            "and command workflow triggers."
        ),
        default_auth_type=ConnectionAuthType.HMAC,
        supports_discovery=False,
        supports_webhooks=True,
        sample_endpoint_url="https://api.partner.internal/api/v1/ingress/partner",
    ),
    discovery_strategy=DiscoveryStrategy.NONE,
    supports_egress_queue=False,
)

__all__ = ["MANIFEST"]
