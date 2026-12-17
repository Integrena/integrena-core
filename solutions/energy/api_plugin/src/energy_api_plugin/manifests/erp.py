"""Declarative connector manifests for Utility ERP & CIS platforms."""

from __future__ import annotations

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectorCatalogItemDto,
    DiscoveredEntitySchema,
)
from energy_api_plugin.manifests._schemas import (
    CONSUMER_SCHEMA,
    METER_ASSET_SCHEMA,
    PREMISE_SCHEMA,
    SERVICE_ORDER_SCHEMA,
    SERVICE_POINT_SCHEMA,
    WORK_ORDER_SCHEMA,
)
from energy_canonical import ConnectionCategory

_ERP_ENTITIES: tuple[DiscoveredEntitySchema, ...] = (
    CONSUMER_SCHEMA,
    PREMISE_SCHEMA,
    SERVICE_POINT_SCHEMA,
    METER_ASSET_SCHEMA,
    SERVICE_ORDER_SCHEMA,
    WORK_ORDER_SCHEMA,
)

SAP_ISU_MANIFEST = ConnectorCatalogItemDto(
    vendor="sap_isu",
    name="SAP IS-U / S/4HANA Utilities ERP",
    category=ConnectionCategory.ERP,
    protocol=ConnectionProtocol.REST,
    description="Authoritative Meter Assets, Service Orders, and Work Orders master data sync.",
    default_auth_type=ConnectionAuthType.OAUTH2_CC,
    sample_endpoint_url="https://sap-isu.utility.internal/api",
    vendor_aliases=("sap", "erp"),
    fallback_entities=_ERP_ENTITIES,
)

ORACLE_CCB_MANIFEST = ConnectorCatalogItemDto(
    vendor="oracle_ccb",
    name="Oracle Utilities Customer Care & Billing (CC&B)",
    category=ConnectionCategory.ERP,
    protocol=ConnectionProtocol.REST,
    description="Customer accounts, premises, service points, and billing service order sync.",
    default_auth_type=ConnectionAuthType.OAUTH2_CC,
    sample_endpoint_url="https://oracle-ccb.utility.internal/api",
    fallback_entities=_ERP_ENTITIES,
)

ERP_CONNECTOR_MANIFESTS: tuple[ConnectorCatalogItemDto, ...] = (
    SAP_ISU_MANIFEST,
    ORACLE_CCB_MANIFEST,
)
