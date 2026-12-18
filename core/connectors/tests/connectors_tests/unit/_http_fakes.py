"""Typed in-memory HTTP, SOAP, clock, and connection fakes for zero-mock connector tests."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from datetime import UTC, datetime

from connections.domain import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionStatus,
)
from http_client.ports import (
    HttpResponseSnapshot,
    HttpTransportFailure,
    SoapElement,
    SoapResponse,
    SoapVersion,
)
from seedwork import DomainError, JsonDict, Result

FIXED_NOW = datetime(2026, 6, 15, 12, 0, tzinfo=UTC)


def fixed_clock() -> datetime:
    return FIXED_NOW


def json_snapshot(
    url: str,
    payload: object,
    *,
    status_code: int = 200,
    headers: Mapping[str, str] | None = None,
) -> HttpResponseSnapshot:
    hdrs = {"content-type": "application/json"}
    if headers:
        hdrs.update(headers)
    return HttpResponseSnapshot(
        status_code=status_code,
        headers=hdrs,
        body_bytes=json.dumps(payload).encode("utf-8"),
        url=url,
        attempts=1,
    )


def make_connection(
    *,
    connection_id: str = "ig_con_1",
    slug: str = "demo-conn",
    vendor: str = "generic_rest",
    category: str = "GENERIC",
    protocol: ConnectionProtocol = ConnectionProtocol.REST,
    endpoint_url: str = "https://partner.example.com/api",
    auth_type: ConnectionAuthType = ConnectionAuthType.NONE,
    secret_ref: str | None = None,
    status: ConnectionStatus = ConnectionStatus.ACTIVE,
) -> ConnectionSpec:
    return ConnectionSpec(
        id=connection_id,
        slug=slug,
        name=f"Demo {vendor}",
        category=category,
        vendor=vendor,
        protocol=protocol,
        endpoint_url=endpoint_url,
        auth_type=auth_type,
        secret_ref=secret_ref,
        status=status,
        created_at_utc=FIXED_NOW,
        updated_at_utc=FIXED_NOW,
    )


class StubHttpClient:
    def __init__(self, responses: Mapping[str, Result[HttpResponseSnapshot, DomainError]]) -> None:
        self._responses = dict(responses)
        self.calls: list[
            tuple[str, str, Mapping[str, str] | None, Mapping[str, str] | None, bytes | None]
        ] = []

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
        _ = (json_body, content_factory)
        self.calls.append((method, url, headers, params, content))
        res = self._responses.get(url)
        if res is None:
            return Result.ok(
                HttpResponseSnapshot(
                    status_code=404,
                    headers={},
                    body_bytes=b'{"error":"not_found"}',
                    url=url,
                    attempts=1,
                )
            )
        return res


class StubSoapClient:
    def __init__(
        self,
        *,
        response_xml: str = "<Response><transactionID>tx-100</transactionID></Response>",
        status_code: int = 200,
        error: DomainError | None = None,
    ) -> None:
        self._response_xml = response_xml
        self._status_code = status_code
        self._error = error
        self.calls: list[tuple[str, str, str, tuple[SoapElement, ...]]] = []
        self.headers_log: list[Mapping[str, str] | None] = []

    @property
    def soap_version(self) -> SoapVersion:
        return SoapVersion.SOAP_1_1

    async def invoke(
        self,
        *,
        endpoint_url: str,
        service_namespace: str,
        operation_name: str,
        body_fields: Mapping[str, str] | None = None,
        body_elements: tuple[SoapElement, ...] = (),
        custom_headers: tuple[SoapElement, ...] = (),
        soap_action: str | None = None,
        extra_headers: Mapping[str, str] | None = None,
    ) -> Result[SoapResponse, DomainError]:
        res = await self.invoke_detailed(
            endpoint_url=endpoint_url,
            service_namespace=service_namespace,
            operation_name=operation_name,
            body_fields=body_fields,
            body_elements=body_elements,
            custom_headers=custom_headers,
            soap_action=soap_action,
            extra_headers=extra_headers,
        )
        if res.is_err:
            return Result.fail(res.unwrap_err().error)
        return Result.ok(res.unwrap())

    async def invoke_detailed(
        self,
        *,
        endpoint_url: str,
        service_namespace: str,
        operation_name: str,
        body_fields: Mapping[str, str] | None = None,
        body_elements: tuple[SoapElement, ...] = (),
        custom_headers: tuple[SoapElement, ...] = (),
        soap_action: str | None = None,
        extra_headers: Mapping[str, str] | None = None,
    ) -> Result[SoapResponse, HttpTransportFailure]:
        _ = (body_fields, custom_headers, soap_action)
        self.calls.append((endpoint_url, service_namespace, operation_name, body_elements))
        self.headers_log.append(dict(extra_headers) if extra_headers is not None else None)
        if self._error is not None:
            return Result.fail(HttpTransportFailure(error=self._error, is_retryable=False))
        return Result.ok(
            SoapResponse(
                status_code=self._status_code,
                body_xml=self._response_xml,
                raw_envelope_bytes=self._response_xml.encode("utf-8"),
                headers={"content-type": "text/xml"},
            )
        )
