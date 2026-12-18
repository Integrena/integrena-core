"""Unit tests for the API-safe 16-connector manifest registry and isolation invariants."""

from __future__ import annotations

import subprocess
import sys

import pytest

from connections.domain import ConnectionAuthType, ConnectionProtocol
from connections.manifests import ConnectorCatalogItemDto
from connectors import (
    BUILTIN_CONNECTOR_MANIFESTS,
    ConnectorManifest,
    ConnectorManifestRegistry,
    build_builtin_manifest_registry,
)

_EXPECTED_16_VENDORS: frozenset[str] = frozenset(
    {
        "generic_rest",
        "kafka",
        "sftp",
        "webhook",
        "sap_isu",
        "oracle_ccb",
        "ibm_maximo",
        "esri_gis",
        "oracle_mdm",
        "itron_ee",
        "itron",
        "landis_gyr",
        "siemens",
        "sensus",
        "zonos",
        "utility_oms",
    }
)


@pytest.mark.unit
def test_builtin_manifest_registry_contains_all_16_connectors() -> None:
    registry = build_builtin_manifest_registry()
    vendors = {m.vendor for m in registry.list_manifests()}
    assert len(BUILTIN_CONNECTOR_MANIFESTS) == 16
    assert vendors == _EXPECTED_16_VENDORS


@pytest.mark.unit
def test_builtin_manifests_declare_domain_agnostic_fallback_entities() -> None:
    registry = build_builtin_manifest_registry()
    for manifest in registry.list_manifests():
        for entity in manifest.catalog_item.fallback_entities:
            assert entity.canonical_entity_type is None


@pytest.mark.unit
@pytest.mark.parametrize(
    ("alias", "expected_vendor"),
    [
        ("sap", "sap_isu"),
        ("ERP", "sap_isu"),
        ("hes", "landis_gyr"),
        ("mdm", "oracle_mdm"),
        ("oms", "utility_oms"),
        ("eam", "ibm_maximo"),
        ("esri", "esri_gis"),
        ("gis", "esri_gis"),
    ],
)
def test_builtin_manifest_registry_resolves_vendor_aliases(
    alias: str, expected_vendor: str
) -> None:
    registry = build_builtin_manifest_registry()
    found = registry.get_manifest(alias)
    assert found is not None
    assert found.vendor == expected_vendor


@pytest.mark.unit
def test_manifest_registry_rejects_conflicting_vendor_alias() -> None:
    m1 = ConnectorManifest(
        catalog_item=ConnectorCatalogItemDto(
            vendor="alpha",
            name="Alpha",
            category="GENERIC",
            protocol=ConnectionProtocol.REST,
            description="A",
            default_auth_type=ConnectionAuthType.NONE,
            vendor_aliases=("shared",),
        )
    )
    m2 = ConnectorManifest(
        catalog_item=ConnectorCatalogItemDto(
            vendor="beta",
            name="Beta",
            category="GENERIC",
            protocol=ConnectionProtocol.REST,
            description="B",
            default_auth_type=ConnectionAuthType.NONE,
            vendor_aliases=("SHARED",),
        )
    )
    with pytest.raises(ValueError, match="Conflicting connector key 'shared'"):
        ConnectorManifestRegistry((m1, m2))


@pytest.mark.unit
def test_manifest_registry_builds_discovery_catalog_with_module_overlay() -> None:
    registry = build_builtin_manifest_registry()
    catalog = registry.build_discovery_catalog(
        canonical_entity_types=frozenset({"CUSTOMER"}),
        source_entity_mappings={("sap_isu", "BusinessPartner"): "CUSTOMER"},
    )
    sap_entities = {
        e.name: e.canonical_entity_type for e in catalog.fallback_entities_for_vendor("sap")
    }
    assert sap_entities["BusinessPartner"] == "CUSTOMER"
    assert sap_entities["Premise"] is None


@pytest.mark.unit
def test_importing_connectors_root_defers_heavy_worker_sdks() -> None:
    code = (
        "import sys, connectors; "
        "reg = connectors.build_builtin_manifest_registry(); "
        "assert len(reg.list_manifests()) == 16; "
        "forbidden = ('lxml', 'pyarrow', 'confluent_kafka', 'asyncssh', 'connectors.runtime', "
        "'energy_canonical', 'energy_connectors', 'fastapi'); "
        "leaked = [m for m in forbidden if m in sys.modules]; "
        "assert not leaked, f'Leaked modules: {leaked}'"
    )
    proc = subprocess.run([sys.executable, "-c", code], check=False, capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr or proc.stdout
