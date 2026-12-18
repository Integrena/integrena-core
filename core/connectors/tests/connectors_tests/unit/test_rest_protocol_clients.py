"""Zero-mock unit tests for REST protocol connectors (Oracle MDM, OMS, REST HES)."""

from __future__ import annotations

import hashlib

import pytest

from connections.auth import ResolvedConnectionAuth
from connectors.contracts import WireBatchDispatchRequest, WireOperationRequest
from connectors.landis_gyr.client import build_client as build_landis_gyr
from connectors.oms.client import build_client as build_oms
from connectors.oracle_mdm.client import build_client as build_oracle_mdm
from connectors.runtime import ConnectorClientBuildContext
from connectors.sensus.client import build_client as build_sensus
from connectors.siemens.client import build_client as build_siemens
from connectors.zonos.client import build_client as build_zonos
from seedwork import Result

from ._http_fakes import StubHttpClient, fixed_clock, json_snapshot, make_connection
from ._platform_fakes import RecordingDeliveryExecutor, StubClaimCheckRouter


def _rest_ctx(
    vendor: str,
    http_client: StubHttpClient,
    *,
    endpoint_url: str = "https://vendor.example.com/api",
) -> ConnectorClientBuildContext:
    return ConnectorClientBuildContext(
        connection=make_connection(vendor=vendor, endpoint_url=endpoint_url),
        resolved_auth=ResolvedConnectionAuth(headers={"X-API-Key": "secret-key"}),
        http_client=http_client,
        delivery_executor=RecordingDeliveryExecutor(),
        claim_check_router=StubClaimCheckRouter(threshold_bytes=16),
        clock=fixed_clock,
    )


@pytest.mark.unit
async def test_oracle_mdm_client_delivers_inline_batch() -> None:
    url = "https://vendor.example.com/api/v1/batches"
    http = StubHttpClient(
        {url: Result.ok(json_snapshot(url, {"job_id": "MDM-ACK-1"}, status_code=202))}
    )
    client = build_oracle_mdm(_rest_ctx("oracle_mdm", http)).unwrap()
    payload = b"small-csv"
    ok_res = await client.deliver_batch(
        WireBatchDispatchRequest(
            batch_id="bat-mdm-1",
            idempotency_key="idem-mdm-1",
            source_ref_type="INTERVAL_BATCH",
            source_ref_id="bat-mdm-1",
            correlation_id="corr-mdm",
            record_count=2,
            payload_bytes=payload,
            payload_sha256=hashlib.sha256(payload).hexdigest(),
        )
    )
    assert ok_res.is_ok
    assert ok_res.unwrap().external_id == "MDM-ACK-1"


@pytest.mark.unit
async def test_oracle_mdm_client_rejects_digest_mismatch() -> None:
    url = "https://vendor.example.com/api/v1/batches"
    http = StubHttpClient(
        {url: Result.ok(json_snapshot(url, {"job_id": "MDM-ACK-1"}, status_code=202))}
    )
    client = build_oracle_mdm(_rest_ctx("oracle_mdm", http)).unwrap()
    bad_res = await client.deliver_batch(
        WireBatchDispatchRequest(
            batch_id="bat-mdm-2",
            idempotency_key="idem-mdm-2",
            source_ref_type="INTERVAL_BATCH",
            source_ref_id="bat-mdm-2",
            correlation_id="corr-mdm",
            record_count=2,
            payload_bytes=b"small-csv",
            payload_sha256="0" * 64,
        )
    )
    assert bad_res.is_err
    assert bad_res.unwrap_err().code == "BATCH_PAYLOAD_DIGEST_MISMATCH"


@pytest.mark.unit
async def test_oms_client_dispatches_to_outages_endpoint() -> None:
    url = "https://vendor.example.com/api/oms/v1/outages"
    http = StubHttpClient(
        {url: Result.ok(json_snapshot(url, {"job_id": "OMS-7"}, status_code=202))}
    )
    client = build_oms(_rest_ctx("utility_oms", http)).unwrap()
    res = await client.execute_operation(
        WireOperationRequest(
            operation_name="publish_incidents",
            idempotency_key="idem-oms-1",
            source_ref_type="INCIDENT_BATCH",
            source_ref_id="inc-1",
            correlation_id="corr-oms",
            record_count=3,
            payload={"events": []},
        )
    )
    assert res.is_ok
    assert res.unwrap().external_id == "OMS-7"
    assert http.calls[0][1] == url


@pytest.mark.unit
@pytest.mark.parametrize(
    ("vendor", "builder", "expected_path"),
    [
        ("landis_gyr", build_landis_gyr, "/v1/extracts/intervals"),
        ("siemens", build_siemens, "/v1/intervals/extract"),
        ("sensus", build_sensus, "/v1/flexnet/extracts"),
        ("zonos", build_zonos, "/v1/zonos/extracts"),
    ],
)
async def test_rest_hes_clients_route_operations_to_vendor_paths(
    vendor: str,
    builder: object,
    expected_path: str,
) -> None:
    assert callable(builder)
    url = f"https://vendor.example.com/api{expected_path}"
    http = StubHttpClient(
        {url: Result.ok(json_snapshot(url, {"request_id": f"{vendor}-req-1"}, status_code=202))}
    )
    client_res = builder(_rest_ctx(vendor, http))
    assert isinstance(client_res, Result)
    client = client_res.unwrap()
    res = await client.execute_operation(
        WireOperationRequest(
            operation_name="extract_slice",
            idempotency_key=f"idem-{vendor}",
            source_ref_type="EXTRACT_SLICE",
            source_ref_id="slc-1",
            correlation_id="corr-hes",
            record_count=10,
            payload={"slice_id": "slc-1"},
        )
    )
    assert res.is_ok
    assert res.unwrap().external_id == f"{vendor}-req-1"
    assert http.calls[0][1] == url


@pytest.mark.unit
async def test_rest_protocol_client_checks_health() -> None:
    health_url = "https://vendor.example.com/api/health"
    http = StubHttpClient({health_url: Result.ok(json_snapshot(health_url, {"status": "ok"}))})
    client = build_landis_gyr(_rest_ctx("landis_gyr", http)).unwrap()
    assert (await client.check_connection()).is_ok


@pytest.mark.unit
async def test_rest_protocol_client_fetches_entity_page() -> None:
    entity_url = "https://vendor.example.com/api/discovery/entities/EndpointBindings"
    http = StubHttpClient(
        {
            entity_url: Result.ok(
                json_snapshot(
                    entity_url,
                    {"records": [{"device_serial": "D-1"}], "next_cursor": "c2", "has_more": True},
                )
            )
        }
    )
    client = build_landis_gyr(_rest_ctx("landis_gyr", http)).unwrap()
    page = await client.fetch_entity_page("EndpointBindings", cursor="c1", page_size=20)
    assert page.is_ok
    assert page.unwrap().records == ({"device_serial": "D-1"},)


@pytest.mark.unit
@pytest.mark.parametrize("bad_entity", ["../../etc/passwd", "Items?admin=1", "Items#frag"])
async def test_rest_protocol_client_rejects_unsafe_entity_names(bad_entity: str) -> None:
    http = StubHttpClient({})
    client = build_landis_gyr(_rest_ctx("landis_gyr", http)).unwrap()
    res = await client.fetch_entity_page(bad_entity)
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_ENTITY_NAME"


@pytest.mark.unit
async def test_rest_protocol_client_rejects_out_of_bounds_page_size() -> None:
    http = StubHttpClient({})
    client = build_landis_gyr(_rest_ctx("landis_gyr", http)).unwrap()
    res = await client.fetch_entity_page("EndpointBindings", page_size=99_999)
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_PAGE_SIZE"


@pytest.mark.unit
async def test_rest_protocol_client_delivers_claim_check_batch() -> None:
    batch_url = "https://vendor.example.com/api/v1/batches"
    http = StubHttpClient(
        {batch_url: Result.ok(json_snapshot(batch_url, {"job_id": "B-9"}, status_code=202))}
    )
    client = build_landis_gyr(_rest_ctx("landis_gyr", http)).unwrap()
    payload = b"0123456789abcdef0123"
    batch = await client.deliver_batch(
        WireBatchDispatchRequest(
            batch_id="bat-lg-1",
            idempotency_key="idem-lg-1",
            source_ref_type="BATCH",
            source_ref_id="bat-lg-1",
            correlation_id="corr-lg",
            record_count=1,
            payload_bytes=payload,
            payload_sha256=hashlib.sha256(payload).hexdigest(),
        )
    )
    assert batch.is_ok
    assert batch.unwrap().external_id == "B-9"


@pytest.mark.unit
@pytest.mark.parametrize(
    "bad_header", ["x-api-key", "X-API-Key", "Authorization", "Idempotency-Key"]
)
async def test_rest_protocol_client_blocks_case_variant_header_overrides(bad_header: str) -> None:
    http = StubHttpClient({})
    client = build_landis_gyr(_rest_ctx("landis_gyr", http)).unwrap()
    res = await client.execute_operation(
        WireOperationRequest(
            operation_name="extract_slice",
            idempotency_key="idem-hdr-override",
            source_ref_type="SLICE",
            source_ref_id="s-1",
            correlation_id="c-1",
            record_count=1,
            payload={},
            extra_headers={bad_header: "spoofed"},
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "RESERVED_HEADER_OVERRIDE_BLOCKED"
