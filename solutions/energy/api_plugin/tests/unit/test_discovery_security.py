"""Security tests for EnergyDiscoveryCatalog canonical entity type filtering."""

from __future__ import annotations

import pytest

from energy_api_plugin.discovery import EnergyDiscoveryCatalog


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
    catalog = EnergyDiscoveryCatalog()
    assert catalog.normalize_canonical_entity_type(malicious_type) is None
