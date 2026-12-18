"""SRP unit tests for SOAP 1.1/1.2 envelope building, XXE parsing, and SoapMtlsClient."""

from __future__ import annotations

from datetime import datetime

import httpx
import pytest

from http_client import (
    HttpRetryPolicy,
    ResilientHttpClient,
    SoapElement,
    SoapMtlsClient,
    SoapVersion,
    WsSecurityPasswordMode,
    WsSecurityUsernameToken,
    build_soap_envelope_bytes,
    inspect_soap_vendor_body,
    parse_soap_response_bytes,
)

from ._transport_ledger_fakes import StaticResolver


@pytest.mark.unit
def test_soap_envelope_builder_supports_nested_elements_rejects_xml_control_chars() -> None:
    digest_env = build_soap_envelope_bytes(
        service_namespace="http://multispeak.example/v4",
        operation_name="InitiateRead",
        body_elements=(
            SoapElement(
                tag="meterIDs",
                children=(
                    SoapElement(tag="meterID", text="MTR-1<safe>"),
                    SoapElement(tag="meterID", text="MTR-2"),
                ),
            ),
        ),
        custom_headers=(SoapElement(tag="MultiSpeakMsgHeader", attributes=(("Version", "4.1"),)),),
        soap_version=SoapVersion.SOAP_1_2,
        ws_security=WsSecurityUsernameToken(
            username="hes_svc",
            password="secret-password",
            password_mode=WsSecurityPasswordMode.PASSWORD_DIGEST,
        ),
    ).unwrap()
    assert b"PasswordDigest" in digest_env
    assert b"secret-password" not in digest_env
    assert b"&lt;safe&gt;" in digest_env
    assert b"MultiSpeakMsgHeader" in digest_env

    # Trailing newline in NCName rejected (C7)
    assert (
        build_soap_envelope_bytes(
            service_namespace="http://multispeak.example/v4",
            operation_name="InitiateRead\n",
        )
        .unwrap_err()
        .code
        == "INVALID_SOAP_XML_NAME"
    )
    # Braces in namespace rejected (C7)
    assert (
        build_soap_envelope_bytes(
            service_namespace="http://bad{ns}",
            operation_name="Ping",
        )
        .unwrap_err()
        .code
        == "INVALID_SOAP_NAMESPACE"
    )
    # XML 1.0 illegal control char rejected cleanly as Result.fail (C7)
    assert (
        build_soap_envelope_bytes(
            service_namespace="http://multispeak.example/v4",
            operation_name="Ping",
            body_fields={"Note": "bad\x00char"},
        )
        .unwrap_err()
        .code
        == "INVALID_SOAP_XML_CHARACTER"
    )
    # Deeply nested SoapElement tree capped at depth 64 (C7)
    deep = SoapElement(tag="leaf", text="x")
    for _ in range(70):
        deep = SoapElement(tag="node", children=(deep,))
    assert (
        build_soap_envelope_bytes(
            service_namespace="http://multispeak.example/v4",
            operation_name="Deep",
            body_elements=(deep,),
        )
        .unwrap_err()
        .code
        == "SOAP_ELEMENT_DEPTH_EXCEEDED"
    )
    # Naive timestamp rejected
    assert (
        build_soap_envelope_bytes(
            service_namespace="http://ns.example",
            operation_name="Ping",
            now_utc=datetime(2026, 11, 1, 0, 0),
        )
        .unwrap_err()
        .code
        == "NAIVE_TIMESTAMP"
    )


@pytest.mark.unit
def test_soap_parser_blocks_utf16_xxe_allows_cdata_inspects_error_codes() -> None:
    utf16_xxe = (
        '<?xml version="1.0" encoding="utf-16"?><!DOCTYPE x [<!ENTITY e "1">]>'
        '<soapenv:Envelope xmlns:soapenv="http://www.w3.org/2003/05/soap-envelope">'
        "<soapenv:Body/></soapenv:Envelope>"
    ).encode("utf-16")
    assert (
        parse_soap_response_bytes(utf16_xxe, status_code=200, headers={}).unwrap_err().code
        == "SOAP_XXE_BLOCKED"
    )
    cdata_ok = (
        b'<soapenv:Envelope xmlns:soapenv="http://www.w3.org/2003/05/soap-envelope">'
        b"<soapenv:Body><Note><![CDATA[Mentioned <!DOCTYPE html> in note]]></Note></soapenv:Body>"
        b"</soapenv:Envelope>"
    )
    assert parse_soap_response_bytes(cdata_ok, status_code=200, headers={}).is_ok
    assert (
        parse_soap_response_bytes(cdata_ok, status_code=200, headers={}, max_response_bytes=10)
        .unwrap_err()
        .code
        == "SOAP_RESPONSE_TOO_LARGE"
    )

    # Case-insensitive errorCode attribute detected and secrets scrubbed (M8)
    err_body = (
        '<Resp xmlns:ms="http://multispeak.org">'
        '<errorObject ms:errorCode="42" errorString="Bad token Bearer supersecret12345" />'
        "</Resp>"
    )
    inspected = inspect_soap_vendor_body(
        err_body,
        error_tag_names=frozenset({"errorobject"}),
        ack_id_tag_names=("transactionID",),
        vendor_error_code="VENDOR_ERR",
        fallback_ack_id="fb",
    )
    assert inspected.unwrap_err().code == "VENDOR_ERR"
    assert "42" in inspected.unwrap_err().message
    assert "supersecret12345" not in inspected.unwrap_err().message


@pytest.mark.unit
async def test_soap_mtls_client_classifies_client_fault_non_retryable_blocks_headers() -> None:
    client_fault_xml = (
        b'<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/">'
        b"<soapenv:Body><soapenv:Fault><faultcode>soap:Client</faultcode>"
        b"<faultstring>Invalid meter ID</faultstring></soapenv:Fault>"
        b"</soapenv:Body></soapenv:Envelope>"
    )
    server_fault_xml = (
        b'<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/">'
        b"<soapenv:Body><soapenv:Fault><faultcode>soap:Server</faultcode>"
        b"<faultstring>Temporary overload</faultstring></soapenv:Fault>"
        b"</soapenv:Body></soapenv:Envelope>"
    )

    def _handler(req: httpx.Request) -> httpx.Response:
        if "client-fault" in str(req.url):
            return httpx.Response(500, content=client_fault_xml)
        if "server-fault" in str(req.url):
            return httpx.Response(500, content=server_fault_xml)
        if "502" in str(req.url):
            return httpx.Response(502, content=b"<html>502 Bad Gateway</html>")
        return httpx.Response(302, headers={"Location": "https://other.example/soap"})

    async with ResilientHttpClient(
        resolver=StaticResolver(),
        retry_policy=HttpRetryPolicy(max_retries=0),
        transport=httpx.MockTransport(_handler),
    ) as http_client:
        soap = SoapMtlsClient(http_client, soap_version=SoapVersion.SOAP_1_1)
        assert soap.soap_version is SoapVersion.SOAP_1_1

        # SOAP 1.1 Client fault is NON-retryable even on HTTP 500 (M8)
        cf = (
            await soap.invoke_detailed(
                endpoint_url="https://client-fault.utility.example/soap",
                service_namespace="http://ns.example",
                operation_name="Ping",
            )
        ).unwrap_err()
        assert cf.error.code == "SOAP_FAULT"
        assert cf.is_retryable is False

        # SOAP 1.1 Server fault on HTTP 500 IS retryable
        sf = (
            await soap.invoke_detailed(
                endpoint_url="https://server-fault.utility.example/soap",
                service_namespace="http://ns.example",
                operation_name="Ping",
            )
        ).unwrap_err()
        assert sf.error.code == "SOAP_FAULT"
        assert sf.is_retryable is True

        # Non-XML 502 HTML gateway error surfaces as retryable SOAP_HTTP_ERROR
        gw = (
            await soap.invoke_detailed(
                endpoint_url="https://502.utility.example/soap",
                service_namespace="http://ns.example",
                operation_name="Ping",
            )
        ).unwrap_err()
        assert gw.error.code == "SOAP_HTTP_ERROR"
        assert gw.is_retryable is True

        # Reserved header override (SOAPAction / Authorization) rejected (M8)
        hdr_fail = (
            await soap.invoke_detailed(
                endpoint_url="https://other.utility.example/soap",
                service_namespace="http://ns.example",
                operation_name="Ping",
                extra_headers={"SOAPAction": '"evil"'},
            )
        ).unwrap_err()
        assert hdr_fail.error.code == "RESERVED_HEADER_OVERRIDE_BLOCKED"

        # Invalid SOAPAction and 302 redirect rejected
        assert (
            await soap.invoke_detailed(
                endpoint_url="https://other.utility.example/soap",
                service_namespace="http://ns.example",
                operation_name="Ping",
                soap_action='bad"\r\naction',
            )
        ).unwrap_err().error.code == "INVALID_SOAP_ACTION"
        assert (
            await soap.invoke_detailed(
                endpoint_url="https://other.utility.example/soap",
                service_namespace="http://ns.example",
                operation_name="Ping",
            )
        ).unwrap_err().error.code == "SOAP_REDIRECT_BLOCKED"
