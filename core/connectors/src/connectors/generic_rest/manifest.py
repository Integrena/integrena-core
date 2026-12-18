"""Declarative manifest for the generic HTTP / REST API connector."""

from __future__ import annotations

from connections.domain import (
    ConnectionAuthType,
    ConnectionProtocol,
    PlatformConnectionCategory,
)
from connections.manifests import ConnectorCatalogItemDto
from connectors.contracts import (
    ConnectorManifest,
    DeclarativeHttpSpec,
    DiscoveryStrategy,
    HttpActionSpec,
)

MANIFEST = ConnectorManifest(
    catalog_item=ConnectorCatalogItemDto(
        vendor="generic_rest",
        name="HTTP / REST API",
        category=PlatformConnectionCategory.GENERIC,
        protocol=ConnectionProtocol.REST,
        description=(
            "Connect any enterprise or partner system via REST API and live entity discovery."
        ),
        default_auth_type=ConnectionAuthType.API_KEY,
        sample_endpoint_url="https://api.partner.internal",
    ),
    discovery_strategy=DiscoveryStrategy.GENERIC_REST,
    supports_egress_queue=True,
    declarative_http=DeclarativeHttpSpec(
        check_action=HttpActionSpec(path="/health", method="GET"),
        default_entity_path_template="/discovery/entities/{entity_name}",
    ),
)

__all__ = ["MANIFEST"]
