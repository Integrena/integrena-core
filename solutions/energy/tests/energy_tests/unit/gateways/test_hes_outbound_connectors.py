"""SRP unit tests for outbound HES connectors and HesConnectorRegistry."""

from __future__ import annotations

import httpx
import pytest

from delivery_ledger import TwoPhaseDeliveryExecutor
from energy.entities.models import (
    DeviceCommandType,
    HesVendor,
)
from energy.workflows.gateways.hes import (
    HesConnectorRegistry,
    ItronOpenWayHesConnector,
    LandisGyrHesConnector,
    SensusFlexNetHesConnector,
    SiemensEnergyIpHesConnector,
    ZonosHesConnector,
)
from energy.workflows.gateways.ports import DeviceControlCommand, HesSliceDispatchSpec
from http_client import ResilientHttpClient, SoapMtlsClient, SoapVersion

from ._transport_ledger_fakes import InMemoryDeliveryLedgerRepo, StaticResolver, utc


@pytest.mark.unit
async def test_hes_registry_validates_duplicates_unknown_vendors() -> None:
    repo = InMemoryDeliveryLedgerRepo()
    executor = TwoPhaseDeliveryExecutor(repo)
    async with ResilientHttpClient(
        resolver=StaticResolver(),
        transport=httpx.MockTransport(lambda req: httpx.Response(202, json={"requestId": "A"})),
    ) as http_client:
        c1 = LandisGyrHesConnector(
            base_url="https://landis.utility.example",
            http_client=http_client,
            delivery_executor=executor,
        )
        c2 = LandisGyrHesConnector(
            base_url="https://landis2.utility.example",
            http_client=http_client,
            delivery_executor=executor,
        )
        with pytest.raises(ValueError, match="already registered"):
            HesConnectorRegistry((c1, c2))

        registry = HesConnectorRegistry((c1,))
        assert registry.resolve(HesVendor.LANDIS_GYR).unwrap() is c1
        assert registry.resolve("LANDIS_GYR").unwrap() is c1
        assert registry.resolve("   ").unwrap_err().code == "UNSUPPORTED_HES_VENDOR"
        assert registry.resolve("unknown_vendor").unwrap_err().code == "UNSUPPORTED_HES_VENDOR"
        assert registry.resolve(HesVendor.ZONOS).unwrap_err().code == "UNSUPPORTED_HES_VENDOR"


@pytest.mark.unit
async def test_hes_connectors_dispatch_all_five_reject_redirects_multispeak_errors() -> None:
    seen_headers: list[dict[str, str]] = []

    def _hes_handler(request: httpx.Request) -> httpx.Response:
        seen_headers.append(dict(request.headers))
        if "redirect" in str(request.url):
            return httpx.Response(302, headers={"Location": "https://evil.example/steal"})
        if "ms-err" in str(request.url):
            return httpx.Response(
                200,
                content=(
                    b'<soapenv:Envelope xmlns:soapenv="http://www.w3.org/2003/05/soap-envelope">'
                    b"<soapenv:Body><InitiateMeterReadByMeterIDsResponse>"
                    b'<errorObject errorString="Unknown meter MTR-BAD"/>'
                    b"</InitiateMeterReadByMeterIDsResponse></soapenv:Body></soapenv:Envelope>"
                ),
            )
        if "soap" in str(request.url):
            return httpx.Response(
                200,
                content=(
                    b'<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/">'
                    b"<soapenv:Body><Response><transactionID>ITRON-TX-88</transactionID></Response>"
                    b"</soapenv:Body></soapenv:Envelope>"
                ),
            )
        return httpx.Response(202, json={"requestId": f"ACK-{request.url.path}"})

    repo = InMemoryDeliveryLedgerRepo()
    executor = TwoPhaseDeliveryExecutor(repo)
    async with ResilientHttpClient(
        resolver=StaticResolver(),
        transport=httpx.MockTransport(_hes_handler),
    ) as http_client:
        redir_conn = LandisGyrHesConnector(
            base_url="https://redirect.utility.example",
            http_client=http_client,
            delivery_executor=executor,
        )
        assert (
            await redir_conn.dispatch_interval_extract(
                HesSliceDispatchSpec(
                    slice_id="ig_slc_redir",
                    job_id="ig_job_1",
                    correlation_id="corr-r",
                    hes_vendor=HesVendor.LANDIS_GYR,
                    hes_endpoint_key="lg_main",
                    meter_serials=("MTR-1",),
                    range_start_utc=utc(0),
                    range_end_utc=utc(1),
                )
            )
        ).unwrap_err().code == "HES_LANDIS_GYR_REDIRECT_BLOCKED"

        err_itron = ItronOpenWayHesConnector(
            endpoint_url="https://ms-err.utility.example/soap",
            soap_client=SoapMtlsClient(http_client),
            delivery_executor=executor,
        )
        assert (
            await err_itron.dispatch_interval_extract(
                HesSliceDispatchSpec(
                    slice_id="ig_slc_mserr",
                    job_id="ig_job_1",
                    correlation_id="corr-e",
                    hes_vendor=HesVendor.ITRON,
                    hes_endpoint_key="itron_main",
                    meter_serials=("MTR-BAD",),
                    range_start_utc=utc(0),
                    range_end_utc=utc(1),
                )
            )
        ).unwrap_err().code == "HES_ITRON_MULTISPEAK_ERROR"

        registry = HesConnectorRegistry(
            (
                LandisGyrHesConnector(
                    base_url="https://landis.utility.example",
                    http_client=http_client,
                    delivery_executor=executor,
                ),
                ItronOpenWayHesConnector(
                    endpoint_url="https://itron.utility.example/soap",
                    soap_client=SoapMtlsClient(http_client, soap_version=SoapVersion.SOAP_1_1),
                    delivery_executor=executor,
                ),
                ZonosHesConnector(
                    base_url="https://zonos.utility.example",
                    http_client=http_client,
                    delivery_executor=executor,
                ),
                SiemensEnergyIpHesConnector(
                    base_url="https://siemens.utility.example",
                    http_client=http_client,
                    delivery_executor=executor,
                ),
                SensusFlexNetHesConnector(
                    base_url="https://sensus.utility.example",
                    http_client=http_client,
                    delivery_executor=executor,
                ),
            )
        )
        assert len(registry.registered_vendors) == 5
        for vendor in (
            HesVendor.LANDIS_GYR,
            HesVendor.ITRON,
            HesVendor.ZONOS,
            HesVendor.SIEMENS,
            HesVendor.SENSUS,
        ):
            conn = registry.resolve(vendor).unwrap()
            ack = (
                await conn.dispatch_interval_extract(
                    HesSliceDispatchSpec(
                        slice_id=f"ig_slc_{vendor.value}",
                        job_id="ig_job_1",
                        correlation_id="corr-1",
                        hes_vendor=vendor,
                        hes_endpoint_key=f"{vendor.value}_main",
                        meter_serials=("MTR-1", "MTR-2"),
                        range_start_utc=utc(0),
                        range_end_utc=utc(2),
                        callback_url="https://cell.utility.example/cb",
                        idempotency_key="   ",  # Blank falls back to canonical vendor_key (m7)
                    )
                )
            ).unwrap()
            assert ack.vendor_key == vendor.value
            ledger_row = await repo.get_by_idempotency_key(
                f"hes:{vendor.value}:ig_slc_{vendor.value}"
            )
            assert ledger_row is not None
            if vendor is HesVendor.ITRON:
                assert ack.external_request_id == "ITRON-TX-88"

            cmd_ack = (
                await conn.send_device_command(
                    DeviceControlCommand(
                        command_id=f"ig_cmd_{vendor.value}",
                        correlation_id="corr-cmd",
                        hes_vendor=vendor,
                        hes_endpoint_key=f"{vendor.value}_main",
                        meter_serial="MTR-1",
                        hes_device_id="DEV-1",
                        command_type=DeviceCommandType.REMOTE_DISCONNECT,
                        requested_at_utc=utc(3),
                        reason="move-out",
                    )
                )
            ).unwrap()
            assert cmd_ack.vendor_key == vendor.value

        # Verify Itron SOAP forwarded Idempotency-Key & X-Correlation-Id headers (M14)
        assert any(
            h.get("idempotency-key") == "hes:itron:ig_slc_itron"
            and h.get("x-correlation-id") == "corr-1"
            for h in seen_headers
        )
