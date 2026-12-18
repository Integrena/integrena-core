"""Unit tests for Layer-1 connector-owned ManifestDiscoveryCatalog."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping

import pytest

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectorCatalogItemDto,
    DiscoveredEntityField,
    DiscoveredEntitySchema,
    GenericRestDiscoveryConnector,
    ManifestDiscoveryCatalog,
    PlatformConnectionCategory,
)
from http_client import HttpResponseSnapshot
from seedwork import DomainError, JsonDict, Result


def _sample_schema(name: str, canonical: str) -> DiscoveredEntitySchema:
    return DiscoveredEntitySchema(
        name=name,
        canonical_entity_type=canonical,
        primary_key="id",
        fields=(DiscoveredEntityField("id", "string", False),),
    )


def _sample_connector(
    vendor: str,
    *,
    aliases: tuple[str, ...] = (),
    entities: tuple[DiscoveredEntitySchema, ...] = (),
) -> ConnectorCatalogItemDto:
    return ConnectorCatalogItemDto(
        vendor=vendor,
        name=f"{vendor} Connector",
        category="GENERIC",
        protocol=ConnectionProtocol.REST,
        description="Test connector manifest",
        default_auth_type=ConnectionAuthType.API_KEY,
        vendor_aliases=aliases,
        fallback_entities=entities,
    )


@pytest.mark.unit
def test_manifest_discovery_catalog_normalizes_registered_canonical_types() -> None:
    catalog = ManifestDiscoveryCatalog(
        connectors=(),
        canonical_entity_types=frozenset({"WIDGET", "SHIPMENT"}),
    )
    assert catalog.normalize_canonical_entity_type("widget") == "WIDGET"
    assert catalog.normalize_canonical_entity_type("  shipment ") == "SHIPMENT"
    assert catalog.normalize_canonical_entity_type("unknown") is None


@pytest.mark.unit
def test_manifest_discovery_catalog_resolves_vendor_fallback_schemas() -> None:
    schema = _sample_schema("Widgets", "WIDGET")
    catalog = ManifestDiscoveryCatalog(
        connectors=(_sample_connector("acme", aliases=("acme_erp", "erp"), entities=(schema,)),),
        canonical_entity_types=frozenset({"WIDGET"}),
    )
    assert catalog.fallback_entities_for_vendor("acme") == (schema,)
    assert catalog.fallback_entities_for_vendor("ACME_ERP") == (schema,)
    assert catalog.fallback_entities_for_vendor("erp") == (schema,)
    assert catalog.fallback_entities_for_vendor("missing") == ()


@pytest.mark.unit
def test_manifest_discovery_catalog_rejects_duplicate_vendor_key() -> None:
    c1 = _sample_connector("acme")
    c2 = _sample_connector("ACME")
    with pytest.raises(ValueError, match="Conflicting connector discovery key 'acme'"):
        ManifestDiscoveryCatalog(connectors=(c1, c2))


@pytest.mark.unit
def test_manifest_discovery_catalog_rejects_overlapping_vendor_alias() -> None:
    c1 = _sample_connector("acme", aliases=("erp",))
    c2 = _sample_connector("globex", aliases=("ERP",))
    with pytest.raises(ValueError, match="Conflicting connector discovery key 'erp'"):
        ManifestDiscoveryCatalog(connectors=(c1, c2))


@pytest.mark.unit
def test_manifest_discovery_catalog_rejects_empty_canonical_type_token() -> None:
    with pytest.raises(ValueError, match="empty tokens"):
        ManifestDiscoveryCatalog(connectors=(), canonical_entity_types=frozenset({"   "}))


@pytest.mark.unit
def test_manifest_discovery_catalog_rejects_empty_vendor_alias() -> None:
    with pytest.raises(ValueError, match="empty vendor alias"):
        ManifestDiscoveryCatalog(connectors=(_sample_connector("acme", aliases=(" ",)),))


@pytest.mark.unit
def test_manifest_discovery_catalog_rejects_intra_connector_duplicate_alias() -> None:
    with pytest.raises(ValueError, match="duplicate vendor alias 'erp'"):
        ManifestDiscoveryCatalog(connectors=(_sample_connector("acme", aliases=("erp", "ERP")),))


@pytest.mark.unit
def test_manifest_discovery_catalog_rejects_unregistered_fallback_canonical_type() -> None:
    bad_schema = _sample_schema("BadEntity", "UNREGISTERED_TYPE")
    with pytest.raises(ValueError, match="unregistered canonical_entity_type"):
        ManifestDiscoveryCatalog(
            connectors=(_sample_connector("acme", entities=(bad_schema,)),),
            canonical_entity_types=frozenset({"WIDGET"}),
        )


@pytest.mark.unit
def test_manifest_discovery_catalog_rejects_blank_fallback_entity_name() -> None:
    bad_schema = _sample_schema("   ", "WIDGET")
    with pytest.raises(ValueError, match="empty name"):
        ManifestDiscoveryCatalog(
            connectors=(_sample_connector("acme", entities=(bad_schema,)),),
            canonical_entity_types=frozenset({"WIDGET"}),
        )


@pytest.mark.unit
def test_manifest_discovery_catalog_overlays_source_entity_mappings() -> None:
    raw_schema = DiscoveredEntitySchema(
        name="BusinessPartner",
        canonical_entity_type=None,
        primary_key="bp_id",
        fields=(DiscoveredEntityField("bp_id", "string", False),),
    )
    catalog = ManifestDiscoveryCatalog(
        connectors=(_sample_connector("acme_erp", aliases=("acme",), entities=(raw_schema,)),),
        canonical_entity_types=frozenset({"CUSTOMER"}),
        source_entity_mappings={("acme_erp", "BusinessPartner"): "CUSTOMER"},
    )
    resolved = catalog.fallback_entities_for_vendor("acme")
    assert len(resolved) == 1
    assert resolved[0].canonical_entity_type == "CUSTOMER"
    assert catalog.resolve_source_entity_mapping("acme_erp", "BusinessPartner") == "CUSTOMER"
    assert catalog.resolve_source_entity_mapping("acme", "businesspartner") == "CUSTOMER"
    assert catalog.resolve_source_entity_mapping("acme_erp", "Unknown") is None


@pytest.mark.unit
def test_manifest_discovery_catalog_rejects_unregistered_mapping_overlay_type() -> None:
    with pytest.raises(ValueError, match="unregistered canonical_entity_type"):
        ManifestDiscoveryCatalog(
            connectors=(_sample_connector("acme_erp"),),
            canonical_entity_types=frozenset({"CUSTOMER"}),
            source_entity_mappings={("acme_erp", "BusinessPartner"): "UNREGISTERED"},
        )


@pytest.mark.unit
def test_platform_connection_category_exposes_universal_system_categories() -> None:
    assert PlatformConnectionCategory.ERP == "ERP"
    assert PlatformConnectionCategory.CRM == "CRM"
    assert PlatformConnectionCategory.WMS == "WMS"
    assert PlatformConnectionCategory.OBJECT_STORAGE == "OBJECT_STORAGE"
    assert PlatformConnectionCategory.SFTP == "SFTP"


class _OverlayStubHttpClient:
    def __init__(self, payload: dict[str, object], url: str) -> None:
        self._payload = payload
        self._url = url

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        json_body: JsonDict | None = None,
        content: bytes | None = None,
        content_factory: Callable[[], bytes] | None = None,
        params: Mapping[str, str] | None = None,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        _ = (method, headers, json_body, content, content_factory, params)
        return Result.ok(
            HttpResponseSnapshot(
                status_code=200,
                headers={"content-type": "application/json"},
                body_bytes=json.dumps(self._payload).encode("utf-8"),
                url=url,
                attempts=1,
            )
        )


@pytest.mark.unit
async def test_generic_rest_discovery_applies_source_entity_mapping_overlay_to_live_entities() -> (
    None
):
    url = "https://erp.example.com/api/discovery/entities"
    catalog = ManifestDiscoveryCatalog(
        connectors=(_sample_connector("acme_erp", aliases=("acme",)),),
        canonical_entity_types=frozenset({"CUSTOMER"}),
        source_entity_mappings={("acme_erp", "BusinessPartner"): "CUSTOMER"},
    )
    client = _OverlayStubHttpClient(
        {
            "entities": [
                {"name": "BusinessPartner", "primary_key": "bp_id"},
                {"name": "UnmappedTable", "primary_key": "id"},
            ]
        },
        url,
    )
    connector = GenericRestDiscoveryConnector(client, catalog=catalog)
    res = await connector.discover_entities("https://erp.example.com/api", vendor="acme")
    assert res.is_ok
    discovered = {entity.name: entity.canonical_entity_type for entity in res.unwrap()}
    assert discovered == {"BusinessPartner": "CUSTOMER", "UnmappedTable": None}


@pytest.mark.unit
async def test_generic_rest_discovery_applies_overlay_when_canonical_types_empty() -> None:
    url = "https://erp.example.com/api/discovery/entities"
    catalog = ManifestDiscoveryCatalog(
        connectors=(_sample_connector("acme_erp", aliases=("acme",)),),
        source_entity_mappings={("acme", "BusinessPartner"): "customer"},
    )
    client = _OverlayStubHttpClient(
        {"entities": [{"name": "BusinessPartner", "primary_key": "bp_id"}]},
        url,
    )
    connector = GenericRestDiscoveryConnector(client, catalog=catalog)
    res = await connector.discover_entities("https://erp.example.com/api", vendor="acme_erp")
    assert res.is_ok
    assert res.unwrap()[0].canonical_entity_type == "CUSTOMER"


@pytest.mark.unit
def test_manifest_discovery_catalog_expands_alias_keyed_mapping_to_primary_vendor() -> None:
    catalog = ManifestDiscoveryCatalog(
        connectors=(_sample_connector("acme_erp", aliases=("acme",)),),
        source_entity_mappings={("acme", "BusinessPartner"): "customer"},
    )
    assert catalog.resolve_source_entity_mapping("acme_erp", "BusinessPartner") == "CUSTOMER"
    assert catalog.resolve_source_entity_mapping("acme", "BusinessPartner") == "CUSTOMER"


@pytest.mark.unit
def test_manifest_discovery_catalog_rejects_conflicting_alias_mapping_overlay() -> None:
    with pytest.raises(ValueError, match="Conflicting source_entity_mappings"):
        ManifestDiscoveryCatalog(
            connectors=(_sample_connector("acme_erp", aliases=("acme",)),),
            source_entity_mappings={
                ("acme_erp", "BusinessPartner"): "CUSTOMER",
                ("acme", "BusinessPartner"): "LOCATION",
            },
        )
