"""Declarative REST manifest for IBM Maximo Enterprise Asset Management (EAM)."""

from __future__ import annotations

from connections.domain import ConnectionAuthType, ConnectionProtocol
from connections.manifests import (
    ConnectorCatalogItemDto,
    DiscoveredEntityField,
    DiscoveredEntitySchema,
)
from connectors.contracts import (
    ConnectorManifest,
    DeclarativeHttpSpec,
    DiscoveryStrategy,
    HttpActionSpec,
    PaginationConfig,
    PaginationType,
)

_FALLBACK_ENTITIES: tuple[DiscoveredEntitySchema, ...] = (
    DiscoveredEntitySchema(
        name="WorkOrders",
        canonical_entity_type=None,
        primary_key="external_work_order_id",
        description="Field crew inspection, repair, and asset replacement work orders.",
        fields=(
            DiscoveredEntityField("external_work_order_id", "string", False),
            DiscoveredEntityField("asset_id", "string", True),
            DiscoveredEntityField("work_type", "string", False),
            DiscoveredEntityField("status", "string", False),
            DiscoveredEntityField("priority", "integer", False),
            DiscoveredEntityField("assigned_crew", "string", True),
        ),
    ),
    DiscoveredEntitySchema(
        name="ServiceOrders",
        canonical_entity_type=None,
        primary_key="external_order_id",
        description="Asset field service orders.",
        fields=(
            DiscoveredEntityField("external_order_id", "string", False),
            DiscoveredEntityField("order_type", "string", False),
            DiscoveredEntityField("status", "string", False),
        ),
    ),
)

MANIFEST = ConnectorManifest(
    catalog_item=ConnectorCatalogItemDto(
        vendor="ibm_maximo",
        name="IBM Maximo Enterprise Asset Management (EAM)",
        category="EAM",
        protocol=ConnectionProtocol.REST,
        description="Field crew inspection, repair, and asset work order orchestration.",
        default_auth_type=ConnectionAuthType.API_KEY,
        sample_endpoint_url="https://maximo.enterprise.internal/api",
        vendor_aliases=("eam",),
        fallback_entities=_FALLBACK_ENTITIES,
    ),
    discovery_strategy=DiscoveryStrategy.GENERIC_REST,
    supports_egress_queue=True,
    default_max_rps=20.0,
    declarative_http=DeclarativeHttpSpec(
        check_action=HttpActionSpec(path="/health", method="GET"),
        streams={
            "WorkOrders": HttpActionSpec(
                path="/oslc/os/mxwo",
                pagination=PaginationConfig(
                    pagination_type=PaginationType.PAGE,
                    page_size=200,
                    page_param="pageno",
                    limit_param="oslc.pageSize",
                ),
                response_records_path="member",
            ),
            "ServiceOrders": HttpActionSpec(
                path="/oslc/os/mxsr",
                pagination=PaginationConfig(
                    pagination_type=PaginationType.PAGE,
                    page_size=200,
                    page_param="pageno",
                    limit_param="oslc.pageSize",
                ),
                response_records_path="member",
            ),
        },
        write_actions={
            "create_work_order": HttpActionSpec(path="/oslc/os/mxwo", method="POST"),
            "update_work_order": HttpActionSpec(path="/oslc/os/mxwo", method="PATCH"),
        },
    ),
)

__all__ = ["MANIFEST"]
