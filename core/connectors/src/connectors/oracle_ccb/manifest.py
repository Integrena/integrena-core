"""Declarative REST manifest for Oracle Customer Care & Billing (CC&B)."""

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
        name="Accounts",
        canonical_entity_type=None,
        primary_key="account_number",
        description="Customer billing account directory.",
        fields=(
            DiscoveredEntityField("account_number", "string", False),
            DiscoveredEntityField("full_name", "string", False),
            DiscoveredEntityField("account_type", "string", False),
            DiscoveredEntityField("email", "string", True),
            DiscoveredEntityField("lifecycle_status", "string", False),
        ),
    ),
    DiscoveredEntitySchema(
        name="Premises",
        canonical_entity_type=None,
        primary_key="premise_code",
        description="Physical service premise address directory.",
        fields=(
            DiscoveredEntityField("premise_code", "string", False),
            DiscoveredEntityField("street_address", "string", True),
            DiscoveredEntityField("city", "string", True),
            DiscoveredEntityField("postal_code", "string", True),
        ),
    ),
    DiscoveredEntitySchema(
        name="ServicePoints",
        canonical_entity_type=None,
        primary_key="service_point_code",
        description="Delivery point linkages between premises and accounts.",
        fields=(
            DiscoveredEntityField("service_point_code", "string", False),
            DiscoveredEntityField("premise_code", "string", True),
            DiscoveredEntityField("account_number", "string", True),
        ),
    ),
    DiscoveredEntitySchema(
        name="ServiceOrders",
        canonical_entity_type=None,
        primary_key="external_order_id",
        description="Customer service orders and lifecycle requests.",
        fields=(
            DiscoveredEntityField("external_order_id", "string", False),
            DiscoveredEntityField("service_point_id", "string", False),
            DiscoveredEntityField("order_type", "string", False),
            DiscoveredEntityField("status", "string", False),
        ),
    ),
)

_CURSOR_PAGINATION = PaginationConfig(
    pagination_type=PaginationType.CURSOR,
    page_size=250,
    cursor_param="cursor",
    limit_param="limit",
)

MANIFEST = ConnectorManifest(
    catalog_item=ConnectorCatalogItemDto(
        vendor="oracle_ccb",
        name="Oracle Customer Care & Billing (CC&B)",
        category=PlatformConnectionCategory.ERP,
        protocol=ConnectionProtocol.REST,
        description="Customer accounts, premises, service points, and billing service order sync.",
        default_auth_type=ConnectionAuthType.OAUTH2_CC,
        sample_endpoint_url="https://oracle-ccb.enterprise.internal/api",
        fallback_entities=_FALLBACK_ENTITIES,
    ),
    discovery_strategy=DiscoveryStrategy.GENERIC_REST,
    supports_egress_queue=True,
    default_max_rps=25.0,
    declarative_http=DeclarativeHttpSpec(
        check_action=HttpActionSpec(path="/health", method="GET"),
        streams={
            "Accounts": HttpActionSpec(
                path="/v1/accounts",
                pagination=_CURSOR_PAGINATION,
                response_records_path="records",
                response_cursor_path="next_cursor",
            ),
            "Premises": HttpActionSpec(
                path="/v1/premises",
                pagination=_CURSOR_PAGINATION,
                response_records_path="records",
                response_cursor_path="next_cursor",
            ),
            "ServicePoints": HttpActionSpec(
                path="/v1/service-points",
                pagination=_CURSOR_PAGINATION,
                response_records_path="records",
                response_cursor_path="next_cursor",
            ),
            "ServiceOrders": HttpActionSpec(
                path="/v1/service-orders",
                pagination=_CURSOR_PAGINATION,
                response_records_path="records",
                response_cursor_path="next_cursor",
            ),
        },
        write_actions={
            "upsert_service_order": HttpActionSpec(path="/v1/service-orders", method="POST"),
            "update_account_status": HttpActionSpec(path="/v1/accounts/status", method="PATCH"),
        },
    ),
)

__all__ = ["MANIFEST"]
