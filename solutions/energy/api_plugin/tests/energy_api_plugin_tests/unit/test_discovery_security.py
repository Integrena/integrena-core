"""Security tests for connector-owned Energy manifest canonical entity type filtering."""

from __future__ import annotations

import pytest

from connections import ManifestDiscoveryCatalog
from energy_api_plugin import (
    ENERGY_CONNECTOR_CATALOG,
    ENERGY_SUPPORTED_CANONICAL_ENTITY_TYPES,
)


@pytest.mark.unit
@pytest.mark.parametrize(
    "malicious_type",
    [
        "",
        "   ",
        "../METER_ASSET",
        "METER_ASSET; DROP TABLE meter_assets",
        "meter_asset\r\nX-Injected: true",
        "UNKNOWN_VERTICAL_TYPE",
    ],
)
def test_energy_discovery_catalog_rejects_unrecognized_canonical_types(
    malicious_type: str,
) -> None:
    catalog = ManifestDiscoveryCatalog(
        ENERGY_CONNECTOR_CATALOG,
        canonical_entity_types=ENERGY_SUPPORTED_CANONICAL_ENTITY_TYPES,
    )
    assert catalog.normalize_canonical_entity_type(malicious_type) is None
