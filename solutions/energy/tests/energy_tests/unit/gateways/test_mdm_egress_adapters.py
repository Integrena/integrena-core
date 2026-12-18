"""SRP unit tests for Oracle MDM and Itron EE outbound MDM egress adapters."""

from __future__ import annotations

import base64
import hashlib
import json

import httpx
import pytest

from delivery_ledger import DeliveryTransport, TwoPhaseDeliveryExecutor
from energy.entities.models import (
    HesVendor,
    TargetSystem,
)
from energy.workflows.gateways.enterprise import (
    ItronEeMdmEgressAdapter,
    OracleMdmEgressAdapter,
)
from energy.workflows.gateways.ports import BatchDeliveryMetadata
from http_client import (
    ResilientHttpClient,
    SoapMtlsClient,
    encode_inline_xml_safe_or_base64,
)
from storage import ClaimCheckMode
from storage.adapters import ObstoreObjectStorage
from storage.claim_check import ClaimCheckRouter

from ._transport_ledger_fakes import InMemoryDeliveryLedgerRepo, StaticResolver


@pytest.mark.unit
async def test_oracle_mdm_omits_silver_uri_uses_claim_check_base64_roundtrips() -> None:
    captured_bodies: list[dict[str, object]] = []

    def _mdm_handler(req: httpx.Request) -> httpx.Response:
        captured_bodies.append(json.loads(req.content.decode("utf-8")))
        return httpx.Response(200, json={"ackId": "MDM-ACK-1"})

    storage = ObstoreObjectStorage.in_memory()
    repo = InMemoryDeliveryLedgerRepo()
    executor = TwoPhaseDeliveryExecutor(repo, audit_storage=storage)
    claim_check = ClaimCheckRouter(storage, threshold_bytes=64)

    async with ResilientHttpClient(
        resolver=StaticResolver(),
        transport=httpx.MockTransport(_mdm_handler),
    ) as http_client:
        mdm = OracleMdmEgressAdapter(
            endpoint_url="https://mdm.utility.example/api/batches",
            http_client=http_client,
            claim_check_router=claim_check,
            delivery_executor=executor,
        )

        # Digest mismatch rejected before Phase 1 claim
        big_batch = json.dumps({"rows": list(range(10))}).encode("utf-8") * 4
        big_sha = hashlib.sha256(big_batch).hexdigest()
        assert (
            await mdm.deliver_silver_batch(
                payload_bytes=big_batch,
                idempotency_key="mdm:badsha",
                metadata=BatchDeliveryMetadata(
                    batch_id="ig_bat_bad",
                    hes_vendor=HesVendor.ZONOS.value,
                    record_count=40,
                    payload_sha256="0" * 64,
                ),
            )
        ).unwrap_err().code == "BATCH_PAYLOAD_DIGEST_MISMATCH"

        # Claim-Check delivery omits internal silverUri from outbound wire body (m6) & writes claim-check/
        receipt = (
            await mdm.deliver_silver_batch(
                payload_bytes=big_batch,
                idempotency_key="mdm:bat:1",
                metadata=BatchDeliveryMetadata(
                    batch_id="ig_bat_1",
                    hes_vendor=HesVendor.ZONOS.value,
                    record_count=40,
                    payload_sha256=big_sha,
                    correlation_id="corr-mdm",
                    silver_uri="memory://integrena-cell/silver/internal/secret.parquet",
                ),
            )
        ).unwrap()
        assert receipt.transport is DeliveryTransport.OBJECT_CLAIM_CHECK
        assert receipt.outbound_payload_uri is not None
        assert "claim-check/" in receipt.outbound_payload_uri
        assert "silverUri" not in captured_bodies[0]
        assert captured_bodies[0]["deliveryMode"] == ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK.value

        # Non-UTF-8 binary inline batch encodes cleanly as Base64 and round-trips identically (M15)
        binary_payload = b"\xff\xfe\x00\x01binary-parquet-snippet"
        bin_receipt = (
            await mdm.deliver_silver_batch(
                payload_bytes=binary_payload,
                idempotency_key="mdm:bin:1",
                metadata=BatchDeliveryMetadata(
                    batch_id="ig_bat_bin",
                    hes_vendor=HesVendor.ZONOS.value,
                    record_count=1,
                    payload_sha256=hashlib.sha256(binary_payload).hexdigest(),
                ),
            )
        ).unwrap()
        assert bin_receipt.transport is DeliveryTransport.REST
        assert captured_bodies[1]["payloadEncoding"] == "base64"
        encoded_str = captured_bodies[1]["payloadText"]
        assert isinstance(encoded_str, str)
        assert base64.b64decode(encoded_str) == binary_payload


@pytest.mark.unit
async def test_itron_ee_handles_xml_control_chars_headers_claim_check_vendor_errors() -> None:
    captured_requests: list[tuple[dict[str, str], bytes]] = []

    def _iee_handler(request: httpx.Request) -> httpx.Response:
        captured_requests.append((dict(request.headers), request.content))
        if "iee-err" in str(request.url):
            return httpx.Response(
                200,
                content=(
                    b'<soapenv:Envelope xmlns:soapenv="http://www.w3.org/2003/05/soap-envelope">'
                    b"<soapenv:Body><ImportResponse Status='Failed'><Error>Bad XML</Error>"
                    b"</ImportResponse></soapenv:Body></soapenv:Envelope>"
                ),
            )
        return httpx.Response(
            200,
            content=(
                b'<soapenv:Envelope xmlns:soapenv="http://www.w3.org/2003/05/soap-envelope">'
                b"<soapenv:Body><ImportResponse><ImportJobId>IEE-JOB-77</ImportJobId>"
                b"</ImportResponse></soapenv:Body></soapenv:Envelope>"
            ),
        )

    assert encode_inline_xml_safe_or_base64(b"abc\x00def")[1] == "base64"

    storage = ObstoreObjectStorage.in_memory()
    repo = InMemoryDeliveryLedgerRepo()
    executor = TwoPhaseDeliveryExecutor(repo, audit_storage=storage)
    claim_check = ClaimCheckRouter(storage, threshold_bytes=64)

    async with ResilientHttpClient(
        resolver=StaticResolver(),
        transport=httpx.MockTransport(_iee_handler),
    ) as http_client:
        iee = ItronEeMdmEgressAdapter(
            endpoint_url="https://iee.utility.example/soap",
            soap_client=SoapMtlsClient(http_client),
            claim_check_router=claim_check,
            delivery_executor=executor,
        )

        # Reserved SOAPAction override in metadata.extra_headers blocked upfront (C12)
        ctrl_payload = b"<Reads>\x00</Reads>"
        ctrl_sha = hashlib.sha256(ctrl_payload).hexdigest()
        assert (
            await iee.deliver_silver_batch(
                payload_bytes=ctrl_payload,
                idempotency_key="iee:badhdr",
                metadata=BatchDeliveryMetadata(
                    batch_id="ig_bat_hdr",
                    hes_vendor=HesVendor.ITRON.value,
                    record_count=1,
                    payload_sha256=ctrl_sha,
                    extra_headers=(("SOAPAction", '"hacked"'),),
                ),
            )
        ).unwrap_err().code == "RESERVED_HEADER_OVERRIDE_BLOCKED"

        # Inline XML control chars Base64-encoded + headers forwarded (C12)
        receipt = (
            await iee.deliver_silver_batch(
                payload_bytes=ctrl_payload,
                idempotency_key="iee:bat:ctrl",
                metadata=BatchDeliveryMetadata(
                    batch_id="ig_bat_ctrl",
                    hes_vendor=HesVendor.ITRON.value,
                    record_count=1,
                    payload_sha256=ctrl_sha,
                    correlation_id="corr-iee",
                    extra_headers=(("X-Utility-Cell", "cell-west"),),
                ),
            )
        ).unwrap()
        assert receipt.external_ack_id == "IEE-JOB-77"
        assert receipt.target_system == TargetSystem.ITRON_EE.value
        hdrs0, body0 = captured_requests[0]
        assert hdrs0["idempotency-key"] == "iee:bat:ctrl"
        assert hdrs0["x-correlation-id"] == "corr-iee"
        assert hdrs0["x-utility-cell"] == "cell-west"
        assert b"<ns:PayloadEncoding>base64</ns:PayloadEncoding>" in body0

        # Large batch spills via Claim-Check mode (M15)
        big_xml = b"<Reads>" + (b"<R v='1'/>" * 20) + b"</Reads>"
        cc_receipt = (
            await iee.deliver_silver_batch(
                payload_bytes=big_xml,
                idempotency_key="iee:bat:cc",
                metadata=BatchDeliveryMetadata(
                    batch_id="ig_bat_cc",
                    hes_vendor=HesVendor.ITRON.value,
                    record_count=20,
                    payload_sha256=hashlib.sha256(big_xml).hexdigest(),
                ),
            )
        ).unwrap()
        assert cc_receipt.transport is DeliveryTransport.OBJECT_CLAIM_CHECK
        assert cc_receipt.outbound_payload_uri is not None
        assert "claim-check/" in cc_receipt.outbound_payload_uri

        # HTTP 200 Status='Failed' <Error> rejected
        iee_err = ItronEeMdmEgressAdapter(
            endpoint_url="https://iee-err.utility.example/soap",
            soap_client=SoapMtlsClient(http_client),
            claim_check_router=claim_check,
            delivery_executor=executor,
        )
        assert (
            await iee_err.deliver_silver_batch(
                payload_bytes=b"<Reads/>",
                idempotency_key="iee:bat:err",
                metadata=BatchDeliveryMetadata(
                    batch_id="ig_bat_err",
                    hes_vendor=HesVendor.ITRON.value,
                    record_count=1,
                    payload_sha256=hashlib.sha256(b"<Reads/>").hexdigest(),
                ),
            )
        ).unwrap_err().code == "ITRON_EE_SOAP_ERROR"
