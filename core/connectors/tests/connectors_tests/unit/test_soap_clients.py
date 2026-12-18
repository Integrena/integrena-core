"""Zero-mock unit tests for SOAP connector clients (Itron OpenWay, Itron IEE)."""

from __future__ import annotations

import hashlib

import pytest

from connections.auth import ResolvedConnectionAuth
from connections.domain import ConnectionProtocol
from connectors.contracts import WireBatchDispatchRequest, WireOperationRequest
from connectors.itron.client import build_client as build_itron
from connectors.itron_ee.client import build_client as build_itron_ee
from connectors.runtime import ConnectorClientBuildContext
from seedwork import JsonDict

from ._http_fakes import StubHttpClient, StubSoapClient, fixed_clock, make_connection
from ._platform_fakes import RecordingDeliveryExecutor, StubClaimCheckRouter


def _soap_ctx(
    vendor: str,
    *,
    soap_client: StubSoapClient | None = None,
    claim_check: StubClaimCheckRouter | None = None,
    auth_headers: dict[str, str] | None = None,
) -> ConnectorClientBuildContext:
    return ConnectorClientBuildContext(
        connection=make_connection(
            vendor=vendor,
            protocol=ConnectionProtocol.SOAP,
            endpoint_url="https://soap.example.com/service",
        ),
        resolved_auth=ResolvedConnectionAuth(headers=auth_headers or {"X-API-Key": "soap-secret"}),
        http_client=StubHttpClient({}),
        delivery_executor=RecordingDeliveryExecutor(),
        soap_client=soap_client,
        claim_check_router=claim_check or StubClaimCheckRouter(threshold_bytes=16),
        clock=fixed_clock,
    )


@pytest.mark.unit
async def test_itron_multispeak_client_executes_soap_operation() -> None:
    soap = StubSoapClient(response_xml="<Resp><transactionID>MS-900</transactionID></Resp>")
    client = build_itron(_soap_ctx("itron", soap_client=soap)).unwrap()
    res = await client.execute_operation(
        WireOperationRequest(
            operation_name="InitiateMeterReadByMeterNumber",
            idempotency_key="idem-itron-1",
            source_ref_type="EXTRACT_SLICE",
            source_ref_id="slc-1",
            correlation_id="corr-1",
            record_count=1,
            payload={"meterNo": "MTR-1"},
        )
    )
    assert res.is_ok
    assert res.unwrap().external_id == "MS-900"
    assert soap.calls[0][2] == "InitiateMeterReadByMeterNumber"
    assert soap.headers_log[0] is not None
    assert soap.headers_log[0]["X-API-Key"] == "soap-secret"


@pytest.mark.unit
async def test_itron_multispeak_client_fails_on_vendor_soap_error_tag() -> None:
    soap = StubSoapClient(response_xml="<Resp><errorString>Device unreachable</errorString></Resp>")
    client = build_itron(_soap_ctx("itron", soap_client=soap)).unwrap()
    res = await client.execute_operation(
        WireOperationRequest(
            operation_name="InitiateConnectDisconnect",
            idempotency_key="idem-itron-err",
            source_ref_type="COMMAND",
            source_ref_id="cmd-1",
            correlation_id="corr-err",
            record_count=1,
            payload={"meterNo": "MTR-2"},
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "CONNECTOR_ITRON_SOAP_ERROR"


@pytest.mark.unit
async def test_itron_ee_client_delivers_large_batch_via_soap_claim_check_with_auth_headers() -> (
    None
):
    soap = StubSoapClient(response_xml="<ImportResp><ImportJobId>IEE-55</ImportJobId></ImportResp>")
    claim_check = StubClaimCheckRouter(threshold_bytes=8)
    client = build_itron_ee(
        _soap_ctx(
            "itron_ee",
            soap_client=soap,
            claim_check=claim_check,
            auth_headers={"Authorization": "Bearer iee-token"},
        )
    ).unwrap()
    payload = b"0123456789abcdef"
    res = await client.deliver_batch(
        WireBatchDispatchRequest(
            batch_id="bat-iee-1",
            idempotency_key="idem-iee-1",
            source_ref_type="INTERVAL_BATCH",
            source_ref_id="bat-iee-1",
            correlation_id="corr-iee",
            record_count=4,
            payload_bytes=payload,
            payload_sha256=hashlib.sha256(payload).hexdigest(),
        )
    )
    assert res.is_ok
    assert res.unwrap().external_id == "IEE-55"
    assert len(claim_check.uploaded_keys) == 1
    assert soap.headers_log[0] is not None
    assert soap.headers_log[0]["Authorization"] == "Bearer iee-token"


@pytest.mark.unit
async def test_itron_ee_client_delivers_inline_soap_batch() -> None:
    soap = StubSoapClient(
        response_xml="<ImportResp><ImportJobId>IEE-INL</ImportJobId></ImportResp>"
    )
    claim_check = StubClaimCheckRouter(threshold_bytes=1024)
    client = build_itron_ee(
        _soap_ctx("itron_ee", soap_client=soap, claim_check=claim_check)
    ).unwrap()
    payload = b"small"
    res = await client.deliver_batch(
        WireBatchDispatchRequest(
            batch_id="bat-iee-inl",
            idempotency_key="idem-iee-inl",
            source_ref_type="INTERVAL_BATCH",
            source_ref_id="bat-iee-inl",
            correlation_id="corr-iee",
            record_count=1,
            payload_bytes=payload,
            payload_sha256=hashlib.sha256(payload).hexdigest(),
        )
    )
    assert res.is_ok
    assert res.unwrap().external_id == "IEE-INL"
    assert claim_check.uploaded_keys == []


@pytest.mark.unit
async def test_itron_client_rejects_unsupported_modes() -> None:
    soap = StubSoapClient()
    client = build_itron(_soap_ctx("itron", soap_client=soap)).unwrap()
    assert (await client.check_connection()).is_ok
    assert (await client.fetch_entity_page("Endpoints")).is_err
    assert (
        await client.deliver_batch(
            WireBatchDispatchRequest(
                batch_id="b1",
                idempotency_key="k1",
                source_ref_type="BATCH",
                source_ref_id="b1",
                correlation_id="c1",
                record_count=1,
                payload_bytes=b"x",
                payload_sha256=hashlib.sha256(b"x").hexdigest(),
            )
        )
    ).is_err


@pytest.mark.unit
async def test_itron_ee_client_executes_nested_soap_operation() -> None:
    soap = StubSoapClient(response_xml="<Resp><JobId>IEE-OP-1</JobId></Resp>")
    client = build_itron_ee(_soap_ctx("itron_ee", soap_client=soap)).unwrap()
    assert (await client.check_connection()).is_ok
    assert (await client.fetch_entity_page("Readings")).is_err
    res = await client.execute_operation(
        WireOperationRequest(
            operation_name="SubmitValidation",
            idempotency_key="idem-iee-op",
            source_ref_type="BATCH",
            source_ref_id="b-1",
            correlation_id="c-1",
            record_count=2,
            payload={
                "header": {"source": "cell-1"},
                "items": [{"id": "1"}, "raw-tag"],
            },
        )
    )
    assert res.is_ok
    assert res.unwrap().external_id == "IEE-OP-1"


@pytest.mark.unit
async def test_itron_client_rejects_excessively_nested_soap_payload() -> None:
    soap = StubSoapClient()
    client = build_itron(_soap_ctx("itron", soap_client=soap)).unwrap()
    nested: JsonDict = {"leaf": "x"}
    for _ in range(70):
        nested = {"child": nested}
    res = await client.execute_operation(
        WireOperationRequest(
            operation_name="DeepOp",
            idempotency_key="idem-deep",
            source_ref_type="CMD",
            source_ref_id="c-deep",
            correlation_id="corr-deep",
            record_count=1,
            payload=nested,
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "SOAP_PAYLOAD_DEPTH_EXCEEDED"
