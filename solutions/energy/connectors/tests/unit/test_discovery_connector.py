"""Unit tests for GenericRestDiscoveryConnector and entity discovery parsing."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping

import pytest

from energy_canonical import CanonicalSyncEntityType
from energy_connectors.discovery import GenericRestDiscoveryConnector
from http_client import HttpResponseSnapshot
from seedwork import DomainError, JsonDict, Result


class _StubHttpClient:
    def __init__(self, responses: dict[str, Result[HttpResponseSnapshot, DomainError]]) -> None:
        self._responses = responses
        self.calls: list[tuple[str, str, Mapping[str, str] | None]] = []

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
        _ = (headers, json_body, content, content_factory)
        self.calls.append((method, url, params))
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
async def test_test_connection_falls_back_to_root_health() -> None:
    client = _StubHttpClient(
        {
            "http://localhost:9100/health": Result.ok(
                _json_snap("http://localhost:9100/health", {"status": "ok"})
            )
        }
    )
    connector = GenericRestDiscoveryConnector(client)
    res = await connector.test_connection("http://localhost:9100/enterprise")
    assert res.is_ok
    assert "HTTP 200 OK" in res.unwrap()


@pytest.mark.unit
async def test_discover_entities_parses_live_rest_response() -> None:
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
    connector = GenericRestDiscoveryConnector(client)
    res = await connector.discover_entities("http://localhost:9100/enterprise", vendor="sap_isu")
    assert res.is_ok
    assert len(res.unwrap()) == 1
    assert res.unwrap()[0].canonical_entity_type is CanonicalSyncEntityType.METER_ASSET
    assert res.unwrap()[0].to_schema_json()["primary_key"] == "meter_serial"


@pytest.mark.unit
async def test_discover_entities_falls_back_to_vendor_catalog_on_404() -> None:
    client = _StubHttpClient({})
    connector = GenericRestDiscoveryConnector(client)
    res = await connector.discover_entities("https://sap.utility.local/soap", vendor="sap_isu")
    assert res.is_ok
    names = [item.name for item in res.unwrap()]
    assert "MeterAssets" in names
    assert "ServiceOrders" in names
    assert "WorkOrders" in names


@pytest.mark.unit
async def test_fetch_entity_batch_parses_page_payload() -> None:
    url = "http://localhost:9100/enterprise/discovery/entities/MeterAssets"
    client = _StubHttpClient(
        {
            url: Result.ok(
                _json_snap(
                    url,
                    {
                        "entity": "MeterAssets",
                        "next_cursor": "2026-12-09T12:00:00+00:00",
                        "records": [{"meter_serial": "LG-1001"}],
                    },
                )
            )
        }
    )
    connector = GenericRestDiscoveryConnector(client)
    res = await connector.fetch_entity_batch(
        "http://localhost:9100/enterprise",
        entity_name="MeterAssets",
        cursor="prev-cursor",
    )
    assert res.is_ok
    assert len(res.unwrap().records) == 1
    assert res.unwrap().next_cursor == "2026-12-09T12:00:00+00:00"
    assert res.unwrap().has_more is True
    assert client.calls[0][2] == {"cursor": "prev-cursor"}


@pytest.mark.unit
async def test_fetch_entity_batch_respects_explicit_has_more_false() -> None:
    url = "http://localhost:9100/enterprise/discovery/entities/MeterAssets"
    client = _StubHttpClient(
        {
            url: Result.ok(
                _json_snap(
                    url,
                    {
                        "entity": "MeterAssets",
                        "next_cursor": "2026-12-09T12:05:00+00:00",
                        "has_more": False,
                        "records": [{"meter_serial": "LG-1001"}],
                    },
                )
            )
        }
    )
    connector = GenericRestDiscoveryConnector(client)
    res = await connector.fetch_entity_batch(
        "http://localhost:9100/enterprise",
        entity_name="MeterAssets",
        cursor="prev-cursor",
    )
    assert res.is_ok
    assert res.unwrap().has_more is False
