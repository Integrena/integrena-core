"""Zero-mock unit tests for DeclarativeHttpConnectorClient across REST connectors."""

from __future__ import annotations

import hashlib

import pytest

from connections.auth import ResolvedConnectionAuth
from connectors import build_builtin_manifest_registry
from connectors.contracts import WireBatchDispatchRequest, WireOperationRequest
from connectors.runtime import ConnectorClientBuildContext, DeclarativeHttpConnectorClient
from http_client.ports import HttpResponseSnapshot
from seedwork import ErrorCategory, Result

from ._http_fakes import StubHttpClient, fixed_clock, json_snapshot, make_connection
from ._platform_fakes import RecordingDeliveryExecutor, StubClaimCheckRouter


def _build_declarative_client(
    vendor: str,
    http_client: StubHttpClient,
    *,
    endpoint_url: str = "https://erp.example.com/api",
    auth_headers: dict[str, str] | None = None,
) -> tuple[DeclarativeHttpConnectorClient, RecordingDeliveryExecutor, StubClaimCheckRouter]:
    manifest = build_builtin_manifest_registry().get_manifest(vendor)
    assert manifest is not None
    assert manifest.declarative_http is not None
    delivery = RecordingDeliveryExecutor()
    claim_check = StubClaimCheckRouter(threshold_bytes=16)
    ctx = ConnectorClientBuildContext(
        connection=make_connection(vendor=vendor, endpoint_url=endpoint_url),
        resolved_auth=ResolvedConnectionAuth(headers=auth_headers or {"X-Api-Key": "secret-val"}),
        http_client=http_client,
        delivery_executor=delivery,
        claim_check_router=claim_check,
        clock=fixed_clock,
    )
    return (
        DeclarativeHttpConnectorClient(manifest=manifest, spec=manifest.declarative_http, ctx=ctx),
        delivery,
        claim_check,
    )


@pytest.mark.unit
async def test_declarative_client_checks_health_endpoint_with_auth_headers() -> None:
    url = "https://erp.example.com/api/health"
    http = StubHttpClient({url: Result.ok(json_snapshot(url, {"status": "ok"}))})
    client, _, _ = _build_declarative_client("generic_rest", http)
    res = await client.check_connection()
    assert res.is_ok
    assert "HTTP 200 OK" in res.unwrap()
    assert http.calls[0][2] == {"X-Api-Key": "secret-val"}


@pytest.mark.unit
async def test_declarative_client_fetches_oracle_ccb_cursor_paginated_stream() -> None:
    url = "https://erp.example.com/api/v1/accounts"
    http = StubHttpClient(
        {
            url: Result.ok(
                json_snapshot(
                    url,
                    {
                        "records": [{"account_number": "A-1"}, {"account_number": "A-2"}],
                        "next_cursor": "cur-2",
                    },
                )
            )
        }
    )
    client, _, _ = _build_declarative_client("oracle_ccb", http)
    res = await client.fetch_entity_page("Accounts", cursor="cur-1", page_size=50)
    assert res.is_ok
    page = res.unwrap()
    assert len(page.records) == 2
    assert page.next_cursor == "cur-2"
    assert page.has_more is True
    assert http.calls[0][3] == {"limit": "50", "cursor": "cur-1"}


@pytest.mark.unit
async def test_declarative_client_clamps_stalled_cursor_pagination() -> None:
    url = "https://erp.example.com/api/v1/accounts"
    http = StubHttpClient(
        {
            url: Result.ok(
                json_snapshot(url, {"records": [{"account_number": "A-1"}], "next_cursor": "same"})
            )
        }
    )
    client, _, _ = _build_declarative_client("oracle_ccb", http)
    res = await client.fetch_entity_page("Accounts", cursor="same")
    assert res.is_ok
    page = res.unwrap()
    assert page.has_more is False
    assert page.next_cursor is None


@pytest.mark.unit
async def test_declarative_client_fetches_ibm_maximo_page_paginated_stream() -> None:
    url = "https://erp.example.com/api/oslc/os/mxwo"
    http = StubHttpClient(
        {url: Result.ok(json_snapshot(url, {"member": [{"external_work_order_id": "WO-1"}]}))}
    )
    client, _, _ = _build_declarative_client("ibm_maximo", http)
    res = await client.fetch_entity_page("WorkOrders", cursor="2", page_size=100)
    assert res.is_ok
    assert res.unwrap().records == ({"external_work_order_id": "WO-1"},)
    assert http.calls[0][3] == {"oslc.pageSize": "100", "pageno": "2"}


@pytest.mark.unit
async def test_declarative_client_fetches_esri_offset_paginated_stream() -> None:
    url = "https://erp.example.com/api/v1/topology/features"
    http = StubHttpClient({url: Result.ok(json_snapshot(url, {"features": [{"node_id": "N-1"}]}))})
    client, _, _ = _build_declarative_client("esri_gis", http)
    res = await client.fetch_entity_page("NetworkTopology", cursor="50", page_size=25)
    assert res.is_ok
    assert res.unwrap().records == ({"node_id": "N-1"},)
    assert http.calls[0][3] == {"resultRecordCount": "25", "resultOffset": "50"}


@pytest.mark.unit
async def test_declarative_client_executes_write_action_through_delivery_ledger() -> None:
    url = "https://erp.example.com/api/v1/service-orders"
    http = StubHttpClient({url: Result.ok(json_snapshot(url, {"id": "SO-99"}, status_code=201))})
    client, delivery, _ = _build_declarative_client("oracle_ccb", http)
    res = await client.execute_operation(
        WireOperationRequest(
            operation_name="upsert_service_order",
            idempotency_key="idem-so-99",
            source_ref_type="SERVICE_ORDER",
            source_ref_id="so-99",
            correlation_id="corr-1",
            record_count=1,
            payload={"order_type": "CONNECT"},
        )
    )
    assert res.is_ok
    receipt = res.unwrap()
    assert receipt.external_id == "SO-99"
    assert receipt.delivery_ledger_id == "ig_dlv_1"
    assert len(delivery.requests) == 1


@pytest.mark.unit
async def test_declarative_client_delivers_large_batch_via_claim_check() -> None:
    url = "https://erp.example.com/api"
    http = StubHttpClient(
        {url: Result.ok(json_snapshot(url, {"job_id": "BATCH-ACK"}, status_code=202))}
    )
    client, _, claim_check = _build_declarative_client("generic_rest", http)
    payload = b"0123456789abcdef0123456789"
    res = await client.deliver_batch(
        WireBatchDispatchRequest(
            batch_id="bat-1",
            idempotency_key="idem-bat-1",
            source_ref_type="BATCH",
            source_ref_id="bat-1",
            correlation_id="corr-bat",
            record_count=5,
            payload_bytes=payload,
            payload_sha256=hashlib.sha256(payload).hexdigest(),
        )
    )
    assert res.is_ok
    assert res.unwrap().external_id == "BATCH-ACK"
    assert len(claim_check.uploaded_keys) == 1


@pytest.mark.unit
async def test_declarative_client_rejects_traversal_entity_name() -> None:
    http = StubHttpClient({})
    client, _, _ = _build_declarative_client("generic_rest", http)
    res = await client.fetch_entity_page("../../etc/passwd")
    assert res.is_err
    assert res.unwrap_err().category is ErrorCategory.VALIDATION


@pytest.mark.unit
async def test_declarative_client_returns_error_on_non_json_stream_response() -> None:
    url = "https://erp.example.com/api/discovery/entities/Widgets"
    http = StubHttpClient(
        {
            url: Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    headers={},
                    body_bytes=b"<html>not json</html>",
                    url=url,
                    attempts=1,
                )
            )
        }
    )
    client, _, _ = _build_declarative_client("generic_rest", http)
    res = await client.fetch_entity_page("Widgets")
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_JSON_RESPONSE"


@pytest.mark.unit
async def test_declarative_client_fails_when_write_action_undeclared_without_path() -> None:
    http = StubHttpClient({})
    client, _, _ = _build_declarative_client("generic_rest", http)
    res = await client.execute_operation(
        WireOperationRequest(
            operation_name="unknown_action",
            idempotency_key="idem-unk",
            source_ref_type="ITEM",
            source_ref_id="i-1",
            correlation_id="c-1",
            record_count=1,
            payload={},
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "WRITE_ACTION_NOT_FOUND"


@pytest.mark.unit
async def test_declarative_client_surfaces_http_error_on_health_check() -> None:
    url = "https://erp.example.com/api/health"
    http = StubHttpClient({url: Result.ok(json_snapshot(url, {"error": "down"}, status_code=503))})
    client, _, _ = _build_declarative_client("generic_rest", http)
    res = await client.check_connection()
    assert res.is_err


@pytest.mark.unit
@pytest.mark.parametrize(
    "bad_header",
    ["X-Api-Key", "x-api-key", "Authorization", "Idempotency-Key", "X-Correlation-Id"],
)
async def test_declarative_client_blocks_caller_reserved_header_overrides(
    bad_header: str,
) -> None:
    http = StubHttpClient({})
    client, _, _ = _build_declarative_client("oracle_ccb", http)
    res = await client.execute_operation(
        WireOperationRequest(
            operation_name="upsert_service_order",
            idempotency_key="idem-hdr-block",
            source_ref_type="SERVICE_ORDER",
            source_ref_id="so-1",
            correlation_id="corr-1",
            record_count=1,
            payload={"order_type": "CONNECT"},
            extra_headers={bad_header: "attacker-value"},
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "RESERVED_HEADER_OVERRIDE_BLOCKED"
    assert http.calls == []


@pytest.mark.unit
async def test_declarative_client_generic_rest_extracts_envelope_records_when_path_is_none() -> (
    None
):
    url = "https://erp.example.com/api/discovery/entities/Invoices"
    http = StubHttpClient(
        {
            url: Result.ok(
                json_snapshot(
                    url,
                    {
                        "records": [{"invoice_id": "INV-1"}, {"invoice_id": "INV-2"}],
                        "next_cursor": "cur-next",
                    },
                )
            )
        }
    )
    client, _, _ = _build_declarative_client("generic_rest", http)
    res = await client.fetch_entity_page("Invoices", page_size=25)
    assert res.is_ok
    page = res.unwrap()
    assert page.records == ({"invoice_id": "INV-1"}, {"invoice_id": "INV-2"})
    assert page.next_cursor == "cur-next"
    assert page.has_more is True


@pytest.mark.unit
async def test_declarative_client_rejects_excessively_nested_json_response() -> None:
    url = "https://erp.example.com/api/discovery/entities/Deep"
    depth = 10_000
    deep_body = ('{"a":' * depth + "1" + "}" * depth).encode("utf-8")
    http = StubHttpClient(
        {
            url: Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    headers={"content-type": "application/json"},
                    body_bytes=deep_body,
                    url=url,
                    attempts=1,
                )
            )
        }
    )
    client, _, _ = _build_declarative_client("generic_rest", http)
    res = await client.fetch_entity_page("Deep")
    assert res.is_err
    assert res.unwrap_err().code == "JSON_DEPTH_EXCEEDED"
