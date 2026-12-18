"""Manifest for the SFTP File Gateway connector."""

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
        vendor="sftp",
        name="SFTP File Gateway",
        category=PlatformConnectionCategory.GATEWAY,
        protocol=ConnectionProtocol.SFTP,
        description=(
            "Secure SSH File Transfer Protocol gateway for scheduled batch file drops and extracts."
        ),
        default_auth_type=ConnectionAuthType.BASIC,
        supports_discovery=False,
        supports_webhooks=False,
        sample_endpoint_url="sftp://files.partner.internal:22/drops",
    ),
    discovery_strategy=DiscoveryStrategy.NONE,
    supports_egress_queue=True,
    client_factory_ref=CallableRef("connectors.sftp.client", "build_client"),
)

__all__ = ["MANIFEST"]
