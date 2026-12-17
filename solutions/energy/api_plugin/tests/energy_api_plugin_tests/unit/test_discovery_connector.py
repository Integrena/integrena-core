"""Unit tests for Energy connector-owned manifests and GenericRestDiscoveryConnector."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping

import pytest

from connections import GenericRestDiscoveryConnector, ManifestDiscoveryCatalog
from energy_api_plugin import (
    ENERGY_CONNECTOR_CATALOG,
    ENERGY_SUPPORTED_CANONICAL_ENTITY_TYPES,
)
from energy_canonical import CanonicalSyncEntityType
from http_client import HttpResponseSnapshot
from seedwork import DomainError, JsonDict, Result


def _energy_catalog() -> ManifestDiscoveryCatalog:
    return ManifestDiscoveryCatalog(
        ENERGY_CONNECTOR_CATALOG,
        canonical_entity_types=ENERGY_SUPPORTED_CANONICAL_ENTITY_TYPES,
    )


class _StubHttpClient:
    def __init__(self, responses: dict[str, Result[HttpResponseSnapshot, DomainError]]) -> None:
        self._responses = responses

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
        res = self._responses.get(url)
        if res is None:
            return Result.ok(
                HttpResponseSnapshot(
                    status_code=404,
                    headers={},
                    body_bytes=b"not found",
                    url=url,
                    attempts=1,
                )
            )
        return res


def _json_snap(url: str, payload: object, status_code: int = 200) -> HttpResponseSnapshot:
    return HttpResponseSnapshot(
        status_code=status_code,
        headers={"content-type": "application/json"},
        body_bytes=json.dumps(payload).encode("utf-8"),
        url=url,
        attempts=1,
    )


@pytest.mark.unit
def test_energy_discovery_catalog_normalizes_all_canonical_sync_types() -> None:
    catalog = _energy_catalog()
    for member in CanonicalSyncEntityType:
        assert catalog.normalize_canonical_entity_type(member.value.lower()) == member.value
    assert catalog.normalize_canonical_entity_type("unknown_entity") is None


@pytest.mark.unit
@pytest.mark.parametrize(
    ("vendor", "expected_names"),
    [
        (
            "sap_isu",
            {
                "Consumers",
                "Premises",
                "ServicePoints",
                "MeterAssets",
                "ServiceOrders",
                "WorkOrders",
            },
        ),
        ("esri_gis", {"GridTopology", "Premises"}),
        ("landis_gyr", {"MeterHesBindings", "IntervalReadings"}),
        ("oracle_mdm", {"IntervalReadings"}),
        ("oms", {"WorkOrders", "ServiceOrders"}),
        ("custom_unknown", set()),
    ],
)
def test_energy_discovery_catalog_returns_vendor_fallback_schemas(
    vendor: str,
    expected_names: set[str],
) -> None:
    catalog = _energy_catalog()
    schemas = catalog.fallback_entities_for_vendor(vendor)
    assert {item.name for item in schemas} == expected_names
    for item in schemas:
        assert item.canonical_entity_type is not None
        assert item.to_schema_json()["primary_key"] == item.primary_key


@pytest.mark.unit
async def test_energy_wired_discovery_connector_parses_live_rest_response() -> None:
    url = "http://localhost:9100/enterprise/discovery/entities"
    client = _StubHttpClient(
        {
            url: Result.ok(
                _json_snap(
                    url,
                    {
                        "entities": [
                            {
                                "name": "MeterAssets",
                                "canonical_entity_type": "METER_ASSET",
                                "primary_key": "meter_serial",
                                "description": "Smart meters",
                                "fields": [
                                    {"name": "meter_serial", "type": "string", "nullable": False}
                                ],
                            }
                        ]
                    },
                )
            )
        }
    )
    connector = GenericRestDiscoveryConnector(client, catalog=_energy_catalog())
    res = await connector.discover_entities("http://localhost:9100/enterprise", vendor="sap_isu")
    assert res.is_ok
    assert len(res.unwrap()) == 1
    assert res.unwrap()[0].canonical_entity_type == CanonicalSyncEntityType.METER_ASSET.value


@pytest.mark.unit
async def test_energy_wired_discovery_connector_falls_back_on_404() -> None:
    client = _StubHttpClient({})
    connector = GenericRestDiscoveryConnector(client, catalog=_energy_catalog())
    res = await connector.discover_entities("https://sap.utility.local/soap", vendor="sap_isu")
    assert res.is_ok
    names = [item.name for item in res.unwrap()]
    assert "MeterAssets" in names
    assert "ServiceOrders" in names
    assert "WorkOrders" in names
