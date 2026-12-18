"""Declarative manifest for the SAP IS-U / S/4HANA ERP OData connector."""

from __future__ import annotations

from connections.domain import (
    ConnectionAuthType,
    ConnectionProtocol,
    PlatformConnectionCategory,
)
from connections.manifests import (
    ConnectorCatalogItemDto,
    DiscoveredEntityField,
    DiscoveredEntitySchema,
)
from connectors.contracts import ConnectorManifest, DiscoveryStrategy
from seedwork import CallableRef

_FALLBACK_ENTITIES: tuple[DiscoveredEntitySchema, ...] = (
    DiscoveredEntitySchema(
        name="BusinessPartner",
        canonical_entity_type=None,
        primary_key="account_number",
        description="SAP IS-U business partner and contract account directory.",
        fields=(
            DiscoveredEntityField("account_number", "string", False),
            DiscoveredEntityField("full_name", "string", False),
            DiscoveredEntityField("partner_category", "string", False),
            DiscoveredEntityField("email", "string", True),
            DiscoveredEntityField("lifecycle_status", "string", False),
        ),
    ),
    DiscoveredEntitySchema(
        name="Premise",
        canonical_entity_type=None,
        primary_key="premise_code",
        description="SAP IS-U physical premise directory.",
        fields=(
            DiscoveredEntityField("premise_code", "string", False),
            DiscoveredEntityField("street_address", "string", True),
            DiscoveredEntityField("city", "string", True),
            DiscoveredEntityField("postal_code", "string", True),
        ),
    ),
    DiscoveredEntitySchema(
        name="Installation",
        canonical_entity_type=None,
        primary_key="service_point_code",
        description="SAP IS-U installation / delivery point registry.",
        fields=(
            DiscoveredEntityField("service_point_code", "string", False),
            DiscoveredEntityField("premise_code", "string", True),
            DiscoveredEntityField("account_number", "string", True),
        ),
    ),
    DiscoveredEntitySchema(
        name="Device",
        canonical_entity_type=None,
        primary_key="device_serial",
        description="SAP IS-U equipment / device master registry.",
        fields=(
            DiscoveredEntityField("device_serial", "string", False),
            DiscoveredEntityField("manufacturer", "string", True),
            DiscoveredEntityField("model_code", "string", True),
            DiscoveredEntityField("lifecycle_status", "string", False),
        ),
    ),
    DiscoveredEntitySchema(
        name="ServiceOrder",
        canonical_entity_type=None,
        primary_key="external_order_id",
        description="SAP IS-U service orders.",
        fields=(
            DiscoveredEntityField("external_order_id", "string", False),
            DiscoveredEntityField("order_type", "string", False),
            DiscoveredEntityField("status", "string", False),
        ),
    ),
    DiscoveredEntitySchema(
        name="WorkOrder",
        canonical_entity_type=None,
        primary_key="external_work_order_id",
        description="SAP PM/IS-U maintenance work orders.",
        fields=(
            DiscoveredEntityField("external_work_order_id", "string", False),
            DiscoveredEntityField("work_type", "string", False),
            DiscoveredEntityField("status", "string", False),
        ),
    ),
)

MANIFEST = ConnectorManifest(
    catalog_item=ConnectorCatalogItemDto(
        vendor="sap_isu",
        name="SAP IS-U / S/4HANA ERP",
        category=PlatformConnectionCategory.ERP,
        protocol=ConnectionProtocol.REST,
        description="OData v2/v4 ERP connector for master data, orders, and device synchronization.",
        default_auth_type=ConnectionAuthType.OAUTH2_CC,
        sample_endpoint_url="https://sap-isu.enterprise.internal/api",
        vendor_aliases=("sap", "erp"),
        fallback_entities=_FALLBACK_ENTITIES,
    ),
    discovery_strategy=DiscoveryStrategy.ODATA,
    supports_egress_queue=True,
    default_max_rps=25.0,
    client_factory_ref=CallableRef("connectors.sap_isu.client", "build_client"),
)

__all__ = ["MANIFEST"]
