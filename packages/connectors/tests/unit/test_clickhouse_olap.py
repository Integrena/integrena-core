"""Unit tests for ClickHouse HTTP / ArrowStream OLAP connector adapter."""

from __future__ import annotations

import json

import httpx
import pytest

from integrena_connectors.olap import (
    ClickHouseHttpAdapter,
    OlapConnectionError,
    OlapQueryError,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_http_adapter_executes_queries_streams_arrow_dedup_token() -> None:
    captured_dedup_tokens: list[str | None] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/ping":
            return httpx.Response(200, text="Ok.\n")
        if request.url.params.get("default_format") == "JSON":
            return httpx.Response(
                200,
                content=json.dumps({"data": [{"meter_serial": "MTR-1", "kwh": 12.5}]}).encode(),
            )
        if "ArrowStream" in request.url.params.get("query", ""):
            captured_dedup_tokens.append(request.url.params.get("insert_deduplication_token"))
        return httpx.Response(200, text="")

    client = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
    adapter = ClickHouseHttpAdapter(
        endpoint_url="http://clickhouse.local:8123",
        database="integrena",
        user="app",
        password="pw",
        client=client,
    )
    assert await adapter.ping() is True
    rows = await adapter.execute_query(
        "SELECT * FROM silver_readings WHERE meter_serial = {serial:String}",
        params={"serial": "MTR-1"},
    )
    assert rows == [{"meter_serial": "MTR-1", "kwh": 12.5}]
    assert await adapter.insert_batch("silver_readings", []) == 0
    assert await adapter.insert_batch("silver_readings", [{"meter_serial": "MTR-1"}]) == 1
    await adapter.insert_arrow_stream("silver_readings", b"")
    await adapter.insert_arrow_stream(
        "silver_readings",
        b"ARROW1\x00\x00",
        dedup_token="ig_bat_1:0",
    )
    assert captured_dedup_tokens == ["ig_bat_1:0"]
    await adapter.close()
    await client.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_http_adapter_rejects_unsafe_table_identifier() -> None:
    client = httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(200)))
    adapter = ClickHouseHttpAdapter(endpoint_url="http://ch:8123", client=client)
    with pytest.raises(ValueError, match="Unsafe SQL identifier"):
        await adapter.insert_arrow_stream("silver; DROP TABLE readings", b"ARROW1")
    await client.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_http_adapter_surfaces_transport_errors() -> None:
    def _err_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/ping":
            raise httpx.ConnectError("refused")
        return httpx.Response(500, text="syntax error")

    client = httpx.AsyncClient(transport=httpx.MockTransport(_err_handler))
    adapter = ClickHouseHttpAdapter(endpoint_url="http://ch:8123", client=client)
    assert await adapter.ping() is False
    with pytest.raises(OlapQueryError):
        await adapter.execute_query("BAD SQL")
    with pytest.raises(OlapQueryError):
        await adapter.insert_batch("silver_readings", [{"a": 1}])
    with pytest.raises(OlapQueryError):
        await adapter.insert_arrow_stream("silver_readings", b"ARROW1")

    def _conn_handler(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("down")

    conn_client = httpx.AsyncClient(transport=httpx.MockTransport(_conn_handler))
    conn_adapter = ClickHouseHttpAdapter(endpoint_url="http://ch:8123", client=conn_client)
    with pytest.raises(OlapConnectionError):
        await conn_adapter.execute_query("SELECT 1")
    with pytest.raises(OlapConnectionError):
        await conn_adapter.insert_batch("silver_readings", [{"a": 1}])
    with pytest.raises(OlapConnectionError):
        await conn_adapter.insert_arrow_stream("silver_readings", b"ARROW1")
    await client.aclose()
    await conn_client.aclose()
