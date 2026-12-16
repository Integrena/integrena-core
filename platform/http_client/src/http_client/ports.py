"""Pure hexagonal outbound HTTP & SOAP client Protocols and immutable DTOs."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from security import scrub_headers
from seedwork import DomainError, JsonDict, Result


@dataclass(frozen=True)
class HttpTransportFailure:
    """Typed failed HTTP/SOAP transport outcome preserving status, scrubbed body, and retryability."""

    error: DomainError
    http_status_code: int | None = None
    response_payload_json: JsonDict | None = None
    is_retryable: bool = False
    retry_after_seconds: float | None = None
    outbound_payload_uri: str | None = None


@dataclass(frozen=True)
class HttpResponseSnapshot:
    """Immutable HTTP response snapshot returned by ``HttpClientPort``."""

    status_code: int
    headers: dict[str, str]
    body_bytes: bytes
    url: str
    attempts: int
    retry_after_seconds: float | None = None

    @property
    def text(self) -> str:
        return self.body_bytes.decode("utf-8", errors="replace")

    def scrubbed_headers(self) -> dict[str, str]:
        return scrub_headers(self.headers)


class HttpClientPort(Protocol):
    """Hexagonal outbound HTTP client port injected into connectors (zero concrete coupling)."""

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
    ) -> Result[HttpResponseSnapshot, DomainError]: ...


class SoapVersion(StrEnum):
    """Supported SOAP envelope protocol versions."""

    SOAP_1_1 = "1.1"
    SOAP_1_2 = "1.2"


@dataclass(frozen=True)
class SoapElement:
    """Immutable recursive XML element DTO supporting nested SOAP structures."""

    tag: str
    text: str | None = None
    attributes: tuple[tuple[str, str], ...] = ()
    children: tuple[SoapElement, ...] = ()
    namespace: str | None = None

    def __post_init__(self) -> None:
        if not self.tag or not self.tag.strip():
            raise ValueError("SoapElement.tag must be non-empty")


@dataclass(frozen=True)
class SoapFault:
    """Structured SOAP 1.1 / 1.2 fault extracted from a SOAP response envelope."""

    code: str
    reason: str
    detail: str | None = None


@dataclass(frozen=True)
class SoapResponse:
    """Parsed XXE-safe SOAP response containing the body element and raw envelope bytes."""

    status_code: int
    body_xml: str
    raw_envelope_bytes: bytes
    headers: dict[str, str]


class SoapClientPort(Protocol):
    """Hexagonal outbound SOAP client port injected into SOAP connectors."""

    @property
    def soap_version(self) -> SoapVersion: ...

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
    ) -> Result[SoapResponse, DomainError]: ...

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
    ) -> Result[SoapResponse, HttpTransportFailure]: ...
