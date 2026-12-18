"""Declarative manifest for Oracle Meter Data Management (MDM) REST connector."""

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
        name="IntervalReadings",
        canonical_entity_type=None,
        primary_key="device_serial",
        description="Validated time-series register interval stream.",
        fields=(
            DiscoveredEntityField("device_serial", "string", False),
            DiscoveredEntityField("interval_start_utc", "datetime", False),
            DiscoveredEntityField("value", "number", False),
            DiscoveredEntityField("channel_code", "string", False),
            DiscoveredEntityField("quality_flag", "string", False),
        ),
    ),
)

MANIFEST = ConnectorManifest(
    catalog_item=ConnectorCatalogItemDto(
        vendor="oracle_mdm",
        name="Oracle Meter Data Management (MDM)",
        category="MDM",
        protocol=ConnectionProtocol.REST,
        description="Validated interval batch delivery (inline REST or Claim-Check) and device directory.",
        default_auth_type=ConnectionAuthType.OAUTH2_CC,
        sample_endpoint_url="https://oracle-mdm.enterprise.internal/api",
        vendor_aliases=("mdm",),
        fallback_entities=_FALLBACK_ENTITIES,
    ),
    discovery_strategy=DiscoveryStrategy.GENERIC_REST,
    supports_egress_queue=True,
    default_max_rps=40.0,
    client_factory_ref=CallableRef("connectors.oracle_mdm.client", "build_client"),
)

__all__ = ["MANIFEST"]
