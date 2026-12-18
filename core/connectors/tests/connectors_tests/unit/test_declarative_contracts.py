"""Pure unit tests for declarative connector contracts, validation, and manifest invariants."""

from __future__ import annotations

import pytest

from connections.domain import ConnectionAuthType, ConnectionProtocol
from connections.manifests import ConnectorCatalogItemDto, DiscoveredEntitySchema
from connectors.contracts import (
    ConnectorManifest,
    ConnectorProperty,
    ConnectorPropertySchema,
    DeclarativeHttpSpec,
    DropdownOption,
    HttpActionSpec,
    PaginationConfig,
    PaginationType,
    PropertyType,
    WireBatchDispatchRequest,
    WireOperationRequest,
)


@pytest.mark.unit
@pytest.mark.parametrize(
    "header",
    [
        "Host",
        "Authorization",
        "Proxy-Authorization",
        "Content-Length",
        "X-API-Key",
        "Idempotency-Key",
        "X-Correlation-Id",
    ],
)
def test_http_action_spec_rejects_blocked_security_headers(header: str) -> None:
    with pytest.raises(ValueError, match="blocked"):
        HttpActionSpec(path="/v1/items", headers={header: "evil"})


@pytest.mark.unit
def test_http_action_spec_rejects_duplicate_case_headers() -> None:
    with pytest.raises(ValueError, match="Duplicate"):
        HttpActionSpec(
            path="/v1/items", headers={"Accept": "application/json", "accept": "text/plain"}
        )


@pytest.mark.unit
@pytest.mark.parametrize(
    "bad_path",
    [
        "",
        "relative/no-slash",
        "https://evil.com/x",
        "//evil.com/x",
        "/v1/../secret",
        "/v1/%2e%2e/secret",
        "/v1/items?x=1",
        "/v1/items#frag",
        "/v1/items\r\nX-Injected: 1",
    ],
)
def test_http_action_spec_rejects_unsafe_paths(bad_path: str) -> None:
    with pytest.raises(ValueError):
        HttpActionSpec(path=bad_path)


@pytest.mark.unit
@pytest.mark.parametrize(
    "bad_template",
    ["no-slash/{entity_name}", "/missing-placeholder", "//evil.com/{entity_name}"],
)
def test_declarative_http_spec_rejects_unsafe_entity_path_template(bad_template: str) -> None:
    with pytest.raises(ValueError):
        DeclarativeHttpSpec(default_entity_path_template=bad_template)


@pytest.mark.unit
@pytest.mark.parametrize("bad_size", [0, -1, True, 99_999])
def test_pagination_config_rejects_invalid_page_size(bad_size: int) -> None:
    with pytest.raises(ValueError):
        PaginationConfig(pagination_type=PaginationType.CURSOR, page_size=bad_size)


@pytest.mark.unit
def test_connector_property_schema_serializes_dropdown_properties() -> None:
    schema = ConnectorPropertySchema(
        properties=(
            ConnectorProperty(
                name="region",
                label="Region",
                property_type=PropertyType.DROPDOWN,
                options=(DropdownOption("US East", "us-east"),),
            ),
        )
    )
    data = schema.to_dict()
    assert isinstance(data["properties"], list)
    assert len(data["properties"]) == 1


@pytest.mark.unit
def test_connector_property_schema_rejects_duplicate_property_names() -> None:
    prop = ConnectorProperty(name="api_key", label="Key", property_type=PropertyType.SECRET_TEXT)
    with pytest.raises(ValueError, match="Duplicate"):
        ConnectorPropertySchema(properties=(prop, prop))


@pytest.mark.unit
def test_connector_manifest_rejects_vertical_canonical_entity_type() -> None:
    bad_item = ConnectorCatalogItemDto(
        vendor="acme",
        name="Acme ERP",
        category="ERP",
        protocol=ConnectionProtocol.REST,
        description="Test",
        default_auth_type=ConnectionAuthType.API_KEY,
        fallback_entities=(
            DiscoveredEntitySchema(
                name="Accounts",
                canonical_entity_type="VERTICAL_TYPE",
                primary_key="id",
            ),
        ),
    )
    with pytest.raises(ValueError, match="canonical_entity_type=None"):
        ConnectorManifest(catalog_item=bad_item)


@pytest.mark.unit
@pytest.mark.parametrize("bad_rps", [0.0, -5.0, float("inf"), float("nan")])
def test_connector_manifest_rejects_non_positive_or_non_finite_max_rps(bad_rps: float) -> None:
    item = ConnectorCatalogItemDto(
        vendor="acme",
        name="Acme",
        category="GENERIC",
        protocol=ConnectionProtocol.REST,
        description="Test",
        default_auth_type=ConnectionAuthType.NONE,
    )
    with pytest.raises(ValueError, match="default_max_rps"):
        ConnectorManifest(catalog_item=item, default_max_rps=bad_rps)


@pytest.mark.unit
def test_declarative_http_spec_wraps_stream_mappings_immutably() -> None:
    spec = DeclarativeHttpSpec(
        check_action=HttpActionSpec(path="/health"),
        streams={"Customers": HttpActionSpec(path="/v1/customers")},
        write_actions={"create_customer": HttpActionSpec(path="/v1/customers", method="POST")},
    )
    assert "Customers" in spec.streams
    assert "create_customer" in spec.write_actions


@pytest.mark.unit
def test_wire_requests_reject_negative_record_count() -> None:
    with pytest.raises(ValueError, match="record_count"):
        WireOperationRequest(
            operation_name="op",
            idempotency_key="k1",
            source_ref_type="REF",
            source_ref_id="id1",
            correlation_id="c1",
            record_count=-1,
            payload={},
        )
    with pytest.raises(ValueError, match="record_count"):
        WireBatchDispatchRequest(
            batch_id="b1",
            idempotency_key="k1",
            source_ref_type="REF",
            source_ref_id="id1",
            correlation_id="c1",
            record_count=-1,
            payload_bytes=b"x",
            payload_sha256="a" * 64,
        )
