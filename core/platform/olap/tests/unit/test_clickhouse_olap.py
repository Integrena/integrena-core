"""Unit tests for ClickHouse HTTP / ArrowStream OLAP connector adapter."""

from __future__ import annotations

import json

import httpx
import pytest

from olap import (
    ClickHouseHttpAdapter,
    OlapErrorCode,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_ping_returns_true_on_ok_response() -> None:
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, text="Ok.\n"))
    )
    adapter = ClickHouseHttpAdapter(
        endpoint_url="http://clickhouse.local:8123",
        database="integrena",
        user="app",
        password="pw",
        client=client,
    )
    assert await adapter.ping() is True
    await adapter.close()
    await client.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_execute_query_returns_ok_rows() -> None:
    def _handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params.get("default_format") == "JSON"
        assert request.url.params.get("param_record_id") == "REC-1"
        assert request.url.params.get("param_active") == "true"
        return httpx.Response(
            200,
            content=json.dumps({"data": [{"record_id": "REC-1", "amount": 12.5}]}).encode(),
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
    adapter = ClickHouseHttpAdapter(endpoint_url="http://clickhouse.local:8123", client=client)
    result = await adapter.execute_query(
        "SELECT * FROM silver_events WHERE record_id = {record_id:String} AND active = {active:Bool}",
        params={"record_id": "REC-1", "active": True},
    )
    assert result.is_ok
    assert result.unwrap() == [{"record_id": "REC-1", "amount": 12.5}]
    await client.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_owned_client_disables_trust_env_and_redirects() -> None:
    adapter = ClickHouseHttpAdapter(endpoint_url="http://clickhouse.local:8123")
    try:
        assert adapter._client._trust_env is False
        assert adapter._client.follow_redirects is False
    finally:
        await adapter.close()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_rejects_unsafe_query_param_key() -> None:
    client = httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(200)))
    adapter = ClickHouseHttpAdapter(endpoint_url="http://ch:8123", client=client)
    res = await adapter.execute_query("SELECT 1", params={"bad-key;drop": "x"})
    assert res.is_err
    assert res.unwrap_err().code == OlapErrorCode.INVALID_IDENTIFIER
    await client.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_insert_batch_returns_row_count() -> None:
    client = httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(200)))
    adapter = ClickHouseHttpAdapter(endpoint_url="http://clickhouse.local:8123", client=client)

    empty_res = await adapter.insert_batch("silver_events", [])
    assert empty_res.is_ok
    assert empty_res.unwrap() == 0

    non_empty_res = await adapter.insert_batch("silver_events", [{"record_id": "REC-1"}])
    assert non_empty_res.is_ok
    assert non_empty_res.unwrap() == 1
    await client.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_insert_arrow_stream_forwards_dedup_token() -> None:
    captured_dedup_tokens: list[str | None] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        if "ArrowStream" in request.url.params.get("query", ""):
            captured_dedup_tokens.append(request.url.params.get("insert_deduplication_token"))
        return httpx.Response(200, text="")

    client = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
    adapter = ClickHouseHttpAdapter(endpoint_url="http://clickhouse.local:8123", client=client)

    empty_res = await adapter.insert_arrow_stream("silver_events", b"")
    assert empty_res.is_ok
    assert empty_res.unwrap() is None

    stream_res = await adapter.insert_arrow_stream(
        "silver_events",
        b"ARROW1\x00\x00",
        dedup_token="ig_bat_1:0",
    )
    assert stream_res.is_ok
    assert stream_res.unwrap() is None
    assert captured_dedup_tokens == ["ig_bat_1:0"]
    await client.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_rejects_unsafe_table_identifier_as_domain_error() -> None:
    client = httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(200)))
    adapter = ClickHouseHttpAdapter(endpoint_url="http://ch:8123", client=client)

    for bad_ident in ("silver; DROP TABLE events", "db..table", "table.", "db.123", "a.b.c"):
        batch_res = await adapter.insert_batch(bad_ident, [])
        assert batch_res.is_err
        assert batch_res.unwrap_err().code == OlapErrorCode.INVALID_IDENTIFIER
        assert batch_res.unwrap_err().retryable is False

    arrow_res = await adapter.insert_arrow_stream("silver; DROP TABLE events", b"ARROW1")
    assert arrow_res.is_err
    assert arrow_res.unwrap_err().code == OlapErrorCode.INVALID_IDENTIFIER
    assert arrow_res.unwrap_err().retryable is False
    await client.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_maps_5xx_response_to_retryable_query_error() -> None:
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(500, text="server overload"))
    )
    adapter = ClickHouseHttpAdapter(endpoint_url="http://ch:8123", client=client)

    query_res = await adapter.execute_query("SELECT 1")
    assert query_res.is_err
    assert query_res.unwrap_err().code == OlapErrorCode.QUERY_ERROR
    assert query_res.unwrap_err().retryable is True

    batch_res = await adapter.insert_batch("silver_events", [{"a": 1}])
    assert batch_res.is_err
    assert batch_res.unwrap_err().code == OlapErrorCode.QUERY_ERROR
    assert batch_res.unwrap_err().retryable is True

    arrow_res = await adapter.insert_arrow_stream("silver_events", b"ARROW1")
    assert arrow_res.is_err
    assert arrow_res.unwrap_err().code == OlapErrorCode.QUERY_ERROR
    assert arrow_res.unwrap_err().retryable is True
    await client.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_maps_4xx_response_to_non_retryable_query_error() -> None:
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(400, text="syntax error"))
    )
    adapter = ClickHouseHttpAdapter(endpoint_url="http://ch:8123", client=client)

    result = await adapter.execute_query("BAD SQL")
    assert result.is_err
    error = result.unwrap_err()
    assert error.code == OlapErrorCode.QUERY_ERROR
    assert error.retryable is False
    await client.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_maps_429_response_to_rate_limited_with_retry_after() -> None:
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(429, headers={"Retry-After": "12"}, text="too many queries")
        )
    )
    adapter = ClickHouseHttpAdapter(endpoint_url="http://ch:8123", client=client)

    result = await adapter.execute_query("SELECT 1")
    assert result.is_err
    error = result.unwrap_err()
    assert error.code == OlapErrorCode.RATE_LIMITED
    assert error.retryable is True
    assert error.retry_after_seconds == 12.0
    await client.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status_code", "expected_code"),
    [
        (401, OlapErrorCode.AUTH_FAILED),
        (403, OlapErrorCode.AUTHORIZATION_FAILED),
    ],
)
async def test_clickhouse_maps_auth_status_to_auth_failed_error(
    status_code: int,
    expected_code: OlapErrorCode,
) -> None:
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(status_code, text="Authentication failed")
        )
    )
    adapter = ClickHouseHttpAdapter(endpoint_url="http://ch:8123", client=client)

    result = await adapter.execute_query("SELECT 1")
    assert result.is_err
    error = result.unwrap_err()
    assert error.code == expected_code
    assert error.retryable is False
    await client.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_accepts_204_no_content_on_insert() -> None:
    client = httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(204)))
    adapter = ClickHouseHttpAdapter(endpoint_url="http://ch:8123", client=client)

    batch_res = await adapter.insert_batch("silver_events", [{"record_id": "REC-1"}])
    assert batch_res.is_ok
    assert batch_res.unwrap() == 1

    arrow_res = await adapter.insert_arrow_stream("silver_events", b"ARROW1")
    assert arrow_res.is_ok
    assert arrow_res.unwrap() is None
    await client.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_maps_malformed_json_to_invalid_response_error() -> None:
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, text="not-json"))
    )
    adapter = ClickHouseHttpAdapter(endpoint_url="http://ch:8123", client=client)

    result = await adapter.execute_query("SELECT 1")
    assert result.is_err
    error = result.unwrap_err()
    assert error.code == OlapErrorCode.INVALID_RESPONSE
    assert error.retryable is False
    await client.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "payload",
    [
        "[]",
        json.dumps({"data": "not-a-list"}),
        json.dumps({"data": [123]}),
    ],
)
async def test_clickhouse_rejects_invalid_json_shape_as_invalid_response(payload: str) -> None:
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, text=payload))
    )
    adapter = ClickHouseHttpAdapter(endpoint_url="http://ch:8123", client=client)

    result = await adapter.execute_query("SELECT 1")
    assert result.is_err
    error = result.unwrap_err()
    assert error.code == OlapErrorCode.INVALID_RESPONSE
    assert error.retryable is False
    await client.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_scrubs_secrets_from_error_message() -> None:
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(500, text="upstream error Bearer super-secret-jwt-token")
        )
    )
    adapter = ClickHouseHttpAdapter(endpoint_url="http://ch:8123", client=client)

    result = await adapter.execute_query("SELECT 1")
    assert result.is_err
    assert "super-secret-jwt-token" not in result.unwrap_err().message
    await client.aclose()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_clickhouse_maps_transport_error_to_retryable_connection_error() -> None:
    def _conn_handler(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("down")

    client = httpx.AsyncClient(transport=httpx.MockTransport(_conn_handler))
    adapter = ClickHouseHttpAdapter(endpoint_url="http://ch:8123", client=client)

    assert await adapter.ping() is False

    query_res = await adapter.execute_query("SELECT 1")
    assert query_res.is_err
    assert query_res.unwrap_err().code == OlapErrorCode.CONNECTION_ERROR
    assert query_res.unwrap_err().retryable is True

    batch_res = await adapter.insert_batch("silver_events", [{"a": 1}])
    assert batch_res.is_err
    assert batch_res.unwrap_err().code == OlapErrorCode.CONNECTION_ERROR
    assert batch_res.unwrap_err().retryable is True

    arrow_res = await adapter.insert_arrow_stream("silver_events", b"ARROW1")
    assert arrow_res.is_err
    assert arrow_res.unwrap_err().code == OlapErrorCode.CONNECTION_ERROR
    assert arrow_res.unwrap_err().retryable is True
    await client.aclose()
