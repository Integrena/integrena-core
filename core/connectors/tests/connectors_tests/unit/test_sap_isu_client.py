"""Zero-mock unit tests for SAP IS-U OData v2/v4 connector client."""

from __future__ import annotations

import pytest

from connections.auth import ResolvedConnectionAuth
from connectors.contracts import WireOperationRequest
from connectors.runtime import ConnectorClientBuildContext
from connectors.sap_isu.client import (
    build_client as build_sap_isu,
)
from connectors.sap_isu.client import (
    extract_sap_odata_entity_id,
)
from entity_map.domain import GlobalEntityMapEntry
from seedwork import Result

from ._http_fakes import FIXED_NOW, StubHttpClient, fixed_clock, json_snapshot, make_connection
from ._platform_fakes import InMemoryGemRepo, RecordingDeliveryExecutor, StubClaimCheckRouter


def _sap_ctx(
    http_client: StubHttpClient,
    *,
    gem_repo: InMemoryGemRepo | None = None,
) -> ConnectorClientBuildContext:
    return ConnectorClientBuildContext(
        connection=make_connection(vendor="sap_isu", endpoint_url="https://sap.example.com/api"),
        resolved_auth=ResolvedConnectionAuth(headers={"Authorization": "Bearer sap-tok"}),
        http_client=http_client,
        delivery_executor=RecordingDeliveryExecutor(),
        claim_check_router=StubClaimCheckRouter(threshold_bytes=16),
        gem_repo=gem_repo,
        clock=fixed_clock,
    )


@pytest.mark.unit
def test_extract_sap_odata_entity_id_supports_v2_body_or_location_header() -> None:
    assert extract_sap_odata_entity_id({"d": {"OrderId": "ORD-1"}}, {}) == "ORD-1"
    assert (
        extract_sap_odata_entity_id(
            {}, {"OData-EntityId": "https://sap/odata/ServiceOrder('SO-77')"}
        )
        == "SO-77"
    )
    assert extract_sap_odata_entity_id({}, {"Location": "/odata/Device(9001)"}) == "9001"


@pytest.mark.unit
async def test_sap_isu_client_checks_health_endpoint() -> None:
    url = "https://sap.example.com/api/health"
    http = StubHttpClient({url: Result.ok(json_snapshot(url, {"status": "ok"}))})
    client = build_sap_isu(_sap_ctx(http)).unwrap()
    res = await client.check_connection()
    assert res.is_ok
    assert "sap_isu" in res.unwrap()


@pytest.mark.unit
async def test_sap_isu_client_creates_registers_gem_then_patches_existing_entity() -> None:
    post_url = "https://sap.example.com/api/odata/ServiceOrder"
    patch_url = "https://sap.example.com/api/odata/ServiceOrder('SAP-42')"
    http = StubHttpClient(
        {
            post_url: Result.ok(
                json_snapshot(post_url, {"d": {"ServiceOrderId": "SAP-42"}}, status_code=201)
            ),
            patch_url: Result.ok(
                json_snapshot(patch_url, {"d": {"ServiceOrderId": "SAP-42"}}, status_code=200)
            ),
        }
    )
    gem = InMemoryGemRepo()
    client = build_sap_isu(_sap_ctx(http, gem_repo=gem)).unwrap()

    create_res = await client.execute_operation(
        WireOperationRequest(
            operation_name="ServiceOrder",
            idempotency_key="idem-1",
            source_ref_type="SERVICE_ORDER",
            source_ref_id="so-1",
            correlation_id="corr-1",
            record_count=1,
            payload={"_gem_entity_type": "SERVICE_ORDER", "Status": "OPEN"},
        )
    )
    assert create_res.is_ok
    assert create_res.unwrap().external_id == "SAP-42"
    assert http.calls[0][0] == "POST"

    update_res = await client.execute_operation(
        WireOperationRequest(
            operation_name="ServiceOrder",
            idempotency_key="idem-2",
            source_ref_type="SERVICE_ORDER",
            source_ref_id="so-1",
            correlation_id="corr-2",
            record_count=1,
            payload={"_gem_entity_type": "SERVICE_ORDER", "Status": "CLOSED"},
        )
    )
    assert update_res.is_ok
    assert http.calls[1][0] == "PATCH"
    assert http.calls[1][1] == patch_url


@pytest.mark.unit
async def test_sap_isu_client_escapes_odata_single_quotes_on_patch_key() -> None:
    patch_url = "https://sap.example.com/api/odata/BusinessPartner('O%27%27Brien')"
    http = StubHttpClient(
        {patch_url: Result.ok(json_snapshot(patch_url, {"d": {"OrderId": "O'Brien"}}))}
    )
    gem = InMemoryGemRepo()
    entry = GlobalEntityMapEntry.create(
        entity_type="ACCOUNT",
        canonical_id="acc-1",
        external_system="sap_isu",
        external_id="O'Brien",
        now_utc=FIXED_NOW,
    ).unwrap()
    assert (await gem.upsert(entry)).is_ok
    client = build_sap_isu(_sap_ctx(http, gem_repo=gem)).unwrap()

    res = await client.execute_operation(
        WireOperationRequest(
            operation_name="BusinessPartner",
            idempotency_key="idem-quote",
            source_ref_type="ACCOUNT",
            source_ref_id="acc-1",
            correlation_id="corr-q",
            record_count=1,
            payload={"_gem_entity_type": "ACCOUNT", "Name": "Updated"},
        )
    )
    assert res.is_ok
    assert http.calls[0][0] == "PATCH"
    assert http.calls[0][1] == patch_url


@pytest.mark.unit
async def test_sap_isu_client_extracts_skiptoken_from_odata_next_link() -> None:
    url = "https://sap.example.com/api/odata/BusinessPartner"
    http = StubHttpClient(
        {
            url: Result.ok(
                json_snapshot(
                    url,
                    {
                        "value": [{"account_number": "BP-1"}],
                        "@odata.nextLink": "https://sap.example.com/api/odata/BusinessPartner?$skiptoken=tok-2&$top=10",
                    },
                )
            )
        }
    )
    client = build_sap_isu(_sap_ctx(http)).unwrap()
    res = await client.fetch_entity_page("BusinessPartner", cursor="tok-1", page_size=10)
    assert res.is_ok
    page = res.unwrap()
    assert page.records == ({"account_number": "BP-1"},)
    assert page.next_cursor == "tok-2"
    assert page.has_more is True
    assert http.calls[0][3] == {"$top": "10", "$format": "json", "$skiptoken": "tok-1"}


@pytest.mark.unit
async def test_sap_isu_client_rejects_caller_auth_header_override() -> None:
    http = StubHttpClient({})
    client = build_sap_isu(_sap_ctx(http)).unwrap()
    res = await client.execute_operation(
        WireOperationRequest(
            operation_name="ServiceOrder",
            idempotency_key="idem-hdr",
            source_ref_type="SERVICE_ORDER",
            source_ref_id="so-9",
            correlation_id="corr-h",
            record_count=1,
            payload={"Status": "OPEN"},
            extra_headers={"authorization": "Bearer attacker"},
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "RESERVED_HEADER_OVERRIDE_BLOCKED"
    assert http.calls == []
