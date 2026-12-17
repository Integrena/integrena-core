"""Unit tests for Layer-1 connector-owned ManifestDiscoveryCatalog."""

from __future__ import annotations

import pytest

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectorCatalogItemDto,
    DiscoveredEntityField,
    DiscoveredEntitySchema,
    ManifestDiscoveryCatalog,
)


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
