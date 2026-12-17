"""Declarative connector manifests for Meter Data Management (MDM) systems."""

from __future__ import annotations

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectorCatalogItemDto,
    DiscoveredEntitySchema,
)
from energy_api_plugin.manifests._schemas import INTERVAL_READINGS_SCHEMA
from energy_canonical import ConnectionCategory

_MDM_ENTITIES: tuple[DiscoveredEntitySchema, ...] = (INTERVAL_READINGS_SCHEMA,)

ORACLE_MDM_MANIFEST = ConnectorCatalogItemDto(
    vendor="oracle_mdm",
    name="Oracle Utilities Meter Data Management",
    category=ConnectionCategory.MDM,
    protocol=ConnectionProtocol.REST,
    description="Validated interval reading delivery and master meter directory.",
    default_auth_type=ConnectionAuthType.OAUTH2_CC,
    sample_endpoint_url="https://oracle-mdm.utility.internal/api",
    vendor_aliases=("mdm",),
    fallback_entities=_MDM_ENTITIES,
)

ITRON_EE_MANIFEST = ConnectorCatalogItemDto(
    vendor="itron_ee",
    name="Itron Enterprise Edition (IEE) MDM",
    category=ConnectionCategory.MDM,
    protocol=ConnectionProtocol.SOAP,
    description="SOAP/XML meter data delivery and enterprise validation acknowledgments.",
    default_auth_type=ConnectionAuthType.MTLS,
    sample_endpoint_url="https://itron-ee.utility.internal/soap",
    fallback_entities=_MDM_ENTITIES,
)

MDM_CONNECTOR_MANIFESTS: tuple[ConnectorCatalogItemDto, ...] = (
    ORACLE_MDM_MANIFEST,
    ITRON_EE_MANIFEST,
)
