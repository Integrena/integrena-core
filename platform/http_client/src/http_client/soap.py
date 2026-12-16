"""Hardened SOAP 1.1/1.2 + WS-Security + mTLS transport client with strict XXE/DTD protection."""

from __future__ import annotations

import base64
import hashlib
import re
import secrets
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum

import lxml.etree as etree
import structlog

from http_client.error_classifier import (
    DEFAULT_RATE_LIMIT_FALLBACK_SECONDS,
    HttpAuthExpiredError,
    HttpAuthForbiddenError,
    HttpRateLimitedError,
    HttpTransientError,
    classify_http_status,
    to_domain_error,
)
from http_client.ports import (
    HttpClientPort,
    HttpTransportFailure,
    SoapClientPort,
    SoapElement,
    SoapFault,
    SoapResponse,
    SoapVersion,
)
from http_client.response_parsing import (
    RESERVED_SOAP_TRANSPORT_HEADER_NAMES,
    is_retryable_transport_error,
    validate_reserved_headers,
)
from security import sanitize_url_for_logging, scrub_string_value, scrub_xml_secrets
from seedwork import (
    DomainError,
    JsonDict,
    PayloadTooLargeError,
    Result,
    UpstreamFailureError,
    ValidationError,
)

logger = structlog.get_logger(__name__)

DEFAULT_MAX_SOAP_RESPONSE_BYTES = 16 * 1024 * 1024  # 16 MiB
_MAX_SOAP_ELEMENT_DEPTH = 64
_SOAP_1_1_NS = "http://schemas.xmlsoap.org/soap/envelope/"
_SOAP_1_2_NS = "http://www.w3.org/2003/05/soap-envelope"
_WSSE_NS = "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd"
_WSU_NS = "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-utility-1.0.xsd"
_PASSWORD_TEXT_TYPE = "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-username-token-profile-1.0#PasswordText"
_PASSWORD_DIGEST_TYPE = "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-username-token-profile-1.0#PasswordDigest"
_BASE64_ENCODING_TYPE = (
    "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-soap-message-security-1.0#Base64Binary"
)
_XML_NCNAME_RE = re.compile(r"\A[A-Za-z_][A-Za-z0-9_.-]*\Z")
_XML_ILLEGAL_CHAR_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f\ud800-\udfff\ufffe\uffff]")
_FORBIDDEN_SOAP_ACTION_RE = re.compile(r'[\x00-\x1f\x7f"]')
_NON_RETRYABLE_FAULT_TOKENS: frozenset[str] = frozenset(
    {"client", "sender", "versionmismatch", "mustunderstand", "dataencodingunknown"}
)
_ERROR_ATTR_NAMES: frozenset[str] = frozenset(
    {
        "errorstring",
        "errorcode",
        "errormessage",
        "message",
        "code",
        "reason",
        "detail",
        "description",
    }
)


class WsSecurityPasswordMode(StrEnum):
    """Explicit WS-Security UsernameToken password encoding mode."""

    PASSWORD_TEXT = "PASSWORD_TEXT"
    PASSWORD_DIGEST = "PASSWORD_DIGEST"


@dataclass(frozen=True)
class WsSecurityUsernameToken:
    """Validated WS-Security UsernameToken credentials (password excluded from repr)."""

    username: str
    password: str = field(repr=False)
    password_mode: WsSecurityPasswordMode = WsSecurityPasswordMode.PASSWORD_DIGEST
    ttl_seconds: int = 300

    def __post_init__(self) -> None:
        if not self.username.strip():
            raise ValueError("WS-Security username must be non-empty")
        if not self.password.strip():
            raise ValueError("WS-Security password must be non-empty")
        if _XML_ILLEGAL_CHAR_RE.search(self.username) or _XML_ILLEGAL_CHAR_RE.search(self.password):
            raise ValueError("WS-Security credentials contain illegal XML 1.0 control characters")
        if isinstance(self.ttl_seconds, bool) or self.ttl_seconds <= 0:
            raise ValueError("WS-Security ttl_seconds must be positive")


def safe_xml_parser() -> etree.XMLParser:
    """Construct an XXE- and entity-expansion-hardened lxml XMLParser."""
    return etree.XMLParser(
        resolve_entities=False,
        no_network=True,
        load_dtd=False,
        dtd_validation=False,
        huge_tree=False,
    )


@dataclass(frozen=True, kw_only=True)
class MalformedSoapPayloadError(UpstreamFailureError):
    """Typed error raised when a SOAP gateway returns malformed XML or a missing Body."""


def _build_soap_http_error(
    *,
    status_code: int,
    headers: Mapping[str, str] | None,
    target_url: str,
    message: str,
    remediation_hint: str,
    retry_after_seconds: float | None,
) -> DomainError:
    classification = classify_http_status(status_code, headers=headers)
    if classification is None:
        raise ValueError(f"_build_soap_http_error called with 2xx status code {status_code}.")
    retry_after_override = (
        retry_after_seconds
        if classification.retryable
        and classification.retry_after_seconds is None
        and retry_after_seconds is not None
        else None
    )
    return to_domain_error(
        classification,
        operation="soap_post",
        target_url=sanitize_url_for_logging(target_url),
        code_override="SOAP_HTTP_ERROR",
        message_override=message,
        remediation_hint_override=remediation_hint,
        retry_after_override=retry_after_override,
    )


def _validate_ncname(name: str, *, label: str) -> DomainError | None:
    if not _XML_NCNAME_RE.match(name):
        return ValidationError(
            code="INVALID_SOAP_XML_NAME",
            message=f"Invalid XML NCName for {label}: '{name}'.",
            remediation_hint="Use valid XML element/attribute names matching [A-Za-z_][A-Za-z0-9_.-]*.",
        )
    return None


def _validate_xml_text(value: str, *, label: str) -> DomainError | None:
    if _XML_ILLEGAL_CHAR_RE.search(value):
        return ValidationError(
            code="INVALID_SOAP_XML_CHARACTER",
            message=f"Illegal XML 1.0 control character in {label}.",
            remediation_hint="Strip NUL/control characters or Base64-encode binary payloads before SOAP serialization.",
        )
    return None


def _validate_xml_namespace(ns: str, *, label: str) -> DomainError | None:
    if "{" in ns or "}" in ns or _XML_ILLEGAL_CHAR_RE.search(ns):
        return ValidationError(
            code="INVALID_SOAP_NAMESPACE",
            message=f"Invalid XML namespace URI for {label}.",
            remediation_hint="Provide a clean XML namespace URI without braces or control characters.",
        )
    return None


def _append_soap_element(
    parent: etree._Element,
    element: SoapElement,
    *,
    default_namespace: str,
    depth: int = 0,
) -> DomainError | None:
    if depth > _MAX_SOAP_ELEMENT_DEPTH:
        return ValidationError(
            code="SOAP_ELEMENT_DEPTH_EXCEEDED",
            message=f"SoapElement nesting exceeded maximum depth of {_MAX_SOAP_ELEMENT_DEPTH}.",
            remediation_hint="Flatten nested SoapElement payload structures.",
        )
    tag_err = _validate_ncname(element.tag, label="element tag")
    if tag_err is not None:
        return tag_err
    ns = element.namespace if element.namespace is not None else default_namespace
    if ns:
        ns_err = _validate_xml_namespace(ns, label=f"element '{element.tag}'")
        if ns_err is not None:
            return ns_err
    qname = f"{{{ns}}}{element.tag}" if ns else element.tag
    attrib: dict[str, str] = {}
    for attr_name, attr_val in element.attributes:
        attr_err = _validate_ncname(attr_name, label=f"attribute on '{element.tag}'")
        if attr_err is not None:
            return attr_err
        val_err = _validate_xml_text(attr_val, label=f"attribute '{attr_name}' on '{element.tag}'")
        if val_err is not None:
            return val_err
        attrib[attr_name] = attr_val
    node = etree.SubElement(parent, qname, attrib=attrib)
    if element.text is not None:
        txt_err = _validate_xml_text(element.text, label=f"text on '{element.tag}'")
        if txt_err is not None:
            return txt_err
        node.text = element.text
    for child in element.children:
        child_err = _append_soap_element(node, child, default_namespace=ns, depth=depth + 1)
        if child_err is not None:
            return child_err
    return None


def build_soap_envelope_bytes(
    *,
    service_namespace: str,
    operation_name: str,
    body_fields: Mapping[str, str] | None = None,
    body_elements: tuple[SoapElement, ...] = (),
    custom_headers: tuple[SoapElement, ...] = (),
    soap_version: SoapVersion = SoapVersion.SOAP_1_2,
    ws_security: WsSecurityUsernameToken | None = None,
    now_utc: datetime | None = None,
) -> Result[bytes, DomainError]:
    """Build a strictly escaped SOAP 1.1/1.2 XML envelope using lxml (zero XML injection)."""
    cleaned_ns = service_namespace.strip()
    if not cleaned_ns:
        return Result.fail(
            ValidationError(
                code="INVALID_SOAP_NAMESPACE",
                message="service_namespace must be non-empty.",
                remediation_hint="Provide the target WSDL XML namespace URI.",
            )
        )
    ns_err = _validate_xml_namespace(cleaned_ns, label="service_namespace")
    if ns_err is not None:
        return Result.fail(ns_err)
    op_err = _validate_ncname(operation_name, label="operation_name")
    if op_err is not None:
        return Result.fail(op_err)
    if now_utc is not None and (now_utc.tzinfo is None or now_utc.utcoffset() is None):
        return Result.fail(
            ValidationError(
                code="NAIVE_TIMESTAMP",
                message="now_utc must be timezone-aware UTC.",
                remediation_hint="Pass an explicit UTC datetime when building SOAP envelopes.",
            )
        )

    soap_ns = _SOAP_1_1_NS if soap_version is SoapVersion.SOAP_1_1 else _SOAP_1_2_NS
    nsmap: dict[str, str] = {"soapenv": soap_ns, "ns": cleaned_ns}
    envelope = etree.Element(f"{{{soap_ns}}}Envelope", nsmap=nsmap)
    header = etree.SubElement(envelope, f"{{{soap_ns}}}Header")

    for custom_hdr in custom_headers:
        hdr_err = _append_soap_element(header, custom_hdr, default_namespace=cleaned_ns)
        if hdr_err is not None:
            return Result.fail(hdr_err)

    if ws_security is not None:
        current = (now_utc or datetime.now(UTC)).astimezone(UTC)
        created_iso = current.strftime("%Y-%m-%dT%H:%M:%SZ")
        expires_iso = (current + timedelta(seconds=ws_security.ttl_seconds)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        sec_nsmap: dict[str, str] = {"wsse": _WSSE_NS, "wsu": _WSU_NS}
        security_el = etree.SubElement(header, f"{{{_WSSE_NS}}}Security", nsmap=sec_nsmap)
        ts_el = etree.SubElement(security_el, f"{{{_WSU_NS}}}Timestamp")
        created_el = etree.SubElement(ts_el, f"{{{_WSU_NS}}}Created")
        created_el.text = created_iso
        expires_el = etree.SubElement(ts_el, f"{{{_WSU_NS}}}Expires")
        expires_el.text = expires_iso

        token_el = etree.SubElement(security_el, f"{{{_WSSE_NS}}}UsernameToken")
        user_el = etree.SubElement(token_el, f"{{{_WSSE_NS}}}Username")
        user_el.text = ws_security.username

        if ws_security.password_mode is WsSecurityPasswordMode.PASSWORD_DIGEST:
            nonce_bytes = secrets.token_bytes(16)
            # WS-Security PasswordDigest spec (OASIS): Base64(SHA-1(nonce + created + password))
            digest_bytes = hashlib.sha1(
                nonce_bytes + created_iso.encode("utf-8") + ws_security.password.encode("utf-8")
            ).digest()
            pw_el = etree.SubElement(
                token_el, f"{{{_WSSE_NS}}}Password", attrib={"Type": _PASSWORD_DIGEST_TYPE}
            )
            pw_el.text = base64.b64encode(digest_bytes).decode("ascii")
            nonce_el = etree.SubElement(
                token_el, f"{{{_WSSE_NS}}}Nonce", attrib={"EncodingType": _BASE64_ENCODING_TYPE}
            )
            nonce_el.text = base64.b64encode(nonce_bytes).decode("ascii")
            tok_created = etree.SubElement(token_el, f"{{{_WSU_NS}}}Created")
            tok_created.text = created_iso
        else:
            pw_el = etree.SubElement(
                token_el, f"{{{_WSSE_NS}}}Password", attrib={"Type": _PASSWORD_TEXT_TYPE}
            )
            pw_el.text = ws_security.password

    body = etree.SubElement(envelope, f"{{{soap_ns}}}Body")
    op_el = etree.SubElement(body, f"{{{cleaned_ns}}}{operation_name}")
    if body_fields:
        for field_name, field_value in body_fields.items():
            fld_err = _validate_ncname(field_name, label="body field")
            if fld_err is not None:
                return Result.fail(fld_err)
            val_err = _validate_xml_text(field_value, label=f"body field '{field_name}'")
            if val_err is not None:
                return Result.fail(val_err)
            child = etree.SubElement(op_el, f"{{{cleaned_ns}}}{field_name}")
            child.text = field_value
    for elem in body_elements:
        elem_err = _append_soap_element(op_el, elem, default_namespace=cleaned_ns)
        if elem_err is not None:
            return Result.fail(elem_err)

    return Result.ok(bytes(etree.tostring(envelope, xml_declaration=True, encoding="utf-8")))


def _local_name(tag: object) -> str:
    if not isinstance(tag, str):
        return ""
    if "}" in tag:
        return tag.rsplit("}", 1)[1]
    return tag


def _extract_soap_fault(fault_el: etree._Element) -> SoapFault:
    code = "UNKNOWN"
    reason = ""
    detail_parts: list[str] = []
    for child in fault_el:
        lname = _local_name(child.tag).lower()
        text_joined = " ".join(
            t.strip() for t in child.itertext() if isinstance(t, str) and t.strip()
        )
        if lname in ("faultcode", "code") and text_joined:
            code = text_joined
        elif lname in ("faultstring", "reason") and text_joined:
            reason = text_joined
        elif lname == "detail" and text_joined:
            detail_parts.append(text_joined)
    if not reason:
        reason = (
            " ".join(t.strip() for t in fault_el.itertext() if isinstance(t, str) and t.strip())
            or "unknown fault"
        )
    return SoapFault(
        code=scrub_string_value(code),
        reason=scrub_xml_secrets(reason),
        detail=scrub_xml_secrets(" ".join(detail_parts)) if detail_parts else None,
    )


def _is_retryable_soap_fault(fault: SoapFault, status_code: int) -> bool:
    """SOAP 1.1 Client / SOAP 1.2 Sender faults are permanent even when returned with HTTP 500."""
    classification = classify_http_status(status_code)
    if classification is None or not classification.retryable:
        return False
    tokens = {part.rsplit(":", 1)[-1].lower() for part in fault.code.split()}
    return not bool(tokens & _NON_RETRYABLE_FAULT_TOKENS)


def _parse_soap_envelope_internal(
    raw_bytes: bytes,
    *,
    status_code: int,
    headers: dict[str, str],
    max_response_bytes: int,
) -> Result[SoapResponse, tuple[DomainError, SoapFault | None]]:
    if len(raw_bytes) > max_response_bytes:
        return Result.fail(
            (
                PayloadTooLargeError(
                    code="SOAP_RESPONSE_TOO_LARGE",
                    message=(
                        f"SOAP XML response ({len(raw_bytes)} bytes) exceeds limit "
                        f"({max_response_bytes} bytes)."
                    ),
                    remediation_hint="Use Claim-Check or paginated extraction for large XML payloads.",
                ),
                None,
            )
        )
    try:
        root = etree.fromstring(raw_bytes, parser=safe_xml_parser())
    except etree.XMLSyntaxError as exc:
        return Result.fail(
            (
                MalformedSoapPayloadError(
                    code="MALFORMED_SOAP_XML",
                    message=f"Invalid SOAP XML response: {scrub_string_value(str(exc))}",
                    remediation_hint="Inspect raw upstream SOAP response payload.",
                ),
                None,
            )
        )
    docinfo = root.getroottree().docinfo
    if docinfo.internalDTD is not None or docinfo.externalDTD is not None or bool(docinfo.doctype):
        return Result.fail(
            (
                ValidationError(
                    code="SOAP_XXE_BLOCKED",
                    message="Rejected SOAP XML response containing DOCTYPE/DTD declaration.",
                    remediation_hint="Disable DTD declarations on upstream SOAP gateway.",
                ),
                None,
            )
        )

    if root.tag == f"{{{_SOAP_1_1_NS}}}Envelope":
        soap_ns = _SOAP_1_1_NS
    elif root.tag == f"{{{_SOAP_1_2_NS}}}Envelope":
        soap_ns = _SOAP_1_2_NS
    else:
        return Result.fail(
            (
                MalformedSoapPayloadError(
                    code="MALFORMED_SOAP_ENVELOPE",
                    message="SOAP response root element is not a valid SOAP 1.1/1.2 Envelope.",
                    remediation_hint="Inspect upstream SOAP envelope namespace and structure.",
                ),
                None,
            )
        )

    body_el = root.find(f"{{{soap_ns}}}Body")
    if body_el is None:
        return Result.fail(
            (
                MalformedSoapPayloadError(
                    code="MALFORMED_SOAP_ENVELOPE",
                    message="SOAP response envelope is missing a Body element.",
                    remediation_hint="Inspect upstream SOAP envelope namespace and structure.",
                ),
                None,
            )
        )

    fault_el = body_el.find(f"{{{soap_ns}}}Fault")
    if fault_el is not None:
        fault = _extract_soap_fault(fault_el)
        detail_suffix = f" ({fault.detail})" if fault.detail else ""
        fault_msg = f"SOAP Fault [{fault.code}] (HTTP {status_code}): {fault.reason}{detail_suffix}"
        fault_hint = "Inspect SOAP fault detail and vendor WSDL contract."
        classification = classify_http_status(status_code, headers=headers)
        if status_code == 429:
            delay = (
                classification.retry_after_seconds
                if classification is not None and classification.retry_after_seconds is not None
                else DEFAULT_RATE_LIMIT_FALLBACK_SECONDS
            )
            return Result.fail(
                (
                    HttpRateLimitedError(
                        code="SOAP_FAULT",
                        message=fault_msg,
                        remediation_hint=fault_hint,
                        retry_after_seconds=delay,
                    ),
                    fault,
                )
            )
        if status_code == 401:
            return Result.fail(
                (
                    HttpAuthExpiredError(
                        code="SOAP_FAULT",
                        message=fault_msg,
                        remediation_hint=fault_hint,
                    ),
                    fault,
                )
            )
        if status_code == 403:
            return Result.fail(
                (
                    HttpAuthForbiddenError(
                        code="SOAP_FAULT",
                        message=fault_msg,
                        remediation_hint=fault_hint,
                    ),
                    fault,
                )
            )
        is_retryable = _is_retryable_soap_fault(fault, status_code)
        fault_error: DomainError = (
            HttpTransientError(
                code="SOAP_FAULT",
                message=fault_msg,
                remediation_hint=fault_hint,
                status_code=status_code,
                retry_after_seconds=(
                    classification.retry_after_seconds if classification is not None else None
                ),
            )
            if is_retryable
            else UpstreamFailureError(
                code="SOAP_FAULT",
                message=fault_msg,
                remediation_hint=fault_hint,
            )
        )
        return Result.fail((fault_error, fault))

    body_xml = etree.tostring(body_el, encoding="unicode")
    return Result.ok(
        SoapResponse(
            status_code=status_code,
            body_xml=body_xml,
            raw_envelope_bytes=raw_bytes,
            headers=headers,
        )
    )


def parse_soap_response_bytes(
    raw_bytes: bytes,
    *,
    status_code: int,
    headers: dict[str, str],
    max_response_bytes: int = DEFAULT_MAX_SOAP_RESPONSE_BYTES,
) -> Result[SoapResponse, DomainError]:
    """Parse a SOAP 1.1/1.2 XML response safely, blocking DOCTYPE/XXE and surfacing SOAP Faults."""
    parsed = _parse_soap_envelope_internal(
        raw_bytes,
        status_code=status_code,
        headers=headers,
        max_response_bytes=max_response_bytes,
    )
    if parsed.is_err:
        return Result.fail(parsed.unwrap_err()[0])
    return Result.ok(parsed.unwrap())


def inspect_soap_vendor_body(
    body_xml: str,
    *,
    error_tag_names: frozenset[str],
    ack_id_tag_names: Sequence[str],
    vendor_error_code: str,
    fallback_ack_id: str,
) -> Result[str, DomainError]:
    """Inspect a parsed SOAP body for HTTP-200 vendor error elements and extract a real ack ID."""
    try:
        body_root = etree.fromstring(body_xml.encode("utf-8"), parser=safe_xml_parser())
    except etree.XMLSyntaxError as exc:
        return Result.fail(
            MalformedSoapPayloadError(
                code="MALFORMED_SOAP_XML",
                message=f"Failed to parse SOAP body XML: {scrub_string_value(str(exc))}",
                remediation_hint="Inspect upstream SOAP response payload.",
            )
        )
    docinfo = body_root.getroottree().docinfo
    if docinfo.internalDTD is not None or docinfo.externalDTD is not None or bool(docinfo.doctype):
        return Result.fail(
            ValidationError(
                code="SOAP_XXE_BLOCKED",
                message="Rejected SOAP body XML containing DOCTYPE/DTD declaration.",
                remediation_hint="Disable DTD declarations on upstream SOAP gateway.",
            )
        )

    lower_error_tags = {name.lower() for name in error_tag_names}
    error_messages: list[str] = []
    for elem in body_root.iter():
        lname = _local_name(elem.tag).lower()
        status_attr = next(
            (
                v.strip().lower()
                for k, v in elem.attrib.items()
                if isinstance(k, str) and isinstance(v, str) and _local_name(k).lower() == "status"
            ),
            "",
        )
        if status_attr in ("failed", "error", "rejected"):
            msg = " ".join(t.strip() for t in elem.itertext() if isinstance(t, str) and t.strip())
            error_messages.append(
                scrub_xml_secrets(msg)
                if msg
                else f"Element '{_local_name(elem.tag)}' reported Status={status_attr}"
            )
        if lname in lower_error_tags:
            text_val = " ".join(
                t.strip() for t in elem.itertext() if isinstance(t, str) and t.strip()
            )
            attr_parts = [
                f"{_local_name(k)}={v.strip()}"
                for k, v in elem.attrib.items()
                if isinstance(k, str)
                and isinstance(v, str)
                and _local_name(k).lower() in _ERROR_ATTR_NAMES
                and v.strip()
            ]
            combined = " ".join((*attr_parts, text_val)).strip()
            if combined:
                error_messages.append(scrub_xml_secrets(combined))
            elif elem.attrib:
                error_messages.append(
                    f"Element '{_local_name(elem.tag)}' reported an unspecified vendor error"
                )

    if error_messages:
        return Result.fail(
            UpstreamFailureError(
                code=vendor_error_code,
                message=(
                    f"Vendor SOAP response reported application error: "
                    f"{'; '.join(error_messages)[:400]}"
                ),
                remediation_hint="Inspect scrubbed response_payload_json for upstream error details.",
            )
        )

    lower_ack_priority = [name.lower() for name in ack_id_tag_names]
    found_by_tag: dict[str, str] = {}
    for elem in body_root.iter():
        lname = _local_name(elem.tag).lower()
        if lname in lower_ack_priority and lname not in found_by_tag:
            text_val = (elem.text or "").strip()
            if text_val:
                found_by_tag[lname] = text_val
        for attr_k, attr_v in elem.attrib.items():
            if not isinstance(attr_k, str) or not isinstance(attr_v, str):
                continue
            al = _local_name(attr_k).lower()
            if al in lower_ack_priority and al not in found_by_tag and attr_v.strip():
                found_by_tag[al] = attr_v.strip()

    for key in lower_ack_priority:
        if key in found_by_tag:
            return Result.ok(found_by_tag[key])
    return Result.ok(fallback_ack_id)


class SoapMtlsClient(SoapClientPort):
    """Async SOAP 1.1/1.2 + WS-Security client delegating HTTP transport to ``HttpClientPort``."""

    def __init__(
        self,
        http_client: HttpClientPort,
        *,
        soap_version: SoapVersion = SoapVersion.SOAP_1_2,
        ws_security: WsSecurityUsernameToken | None = None,
        max_response_bytes: int = DEFAULT_MAX_SOAP_RESPONSE_BYTES,
    ) -> None:
        if max_response_bytes <= 0:
            raise ValueError("max_response_bytes must be positive")
        self._http = http_client
        self._soap_version = soap_version
        self._ws_security = ws_security
        self._max_response_bytes = max_response_bytes

    @property
    def soap_version(self) -> SoapVersion:
        return self._soap_version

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
        detailed = await self.invoke_detailed(
            endpoint_url=endpoint_url,
            service_namespace=service_namespace,
            operation_name=operation_name,
            body_fields=body_fields,
            body_elements=body_elements,
            custom_headers=custom_headers,
            soap_action=soap_action,
            extra_headers=extra_headers,
        )
        if detailed.is_err:
            return Result.fail(detailed.unwrap_err().error)
        return Result.ok(detailed.unwrap())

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
        if soap_action is not None and _FORBIDDEN_SOAP_ACTION_RE.search(soap_action):
            return Result.fail(
                HttpTransportFailure(
                    error=ValidationError(
                        code="INVALID_SOAP_ACTION",
                        message="soap_action contains forbidden quote or control characters.",
                        remediation_hint="Provide a clean URI string for soap_action.",
                    ),
                    is_retryable=False,
                )
            )
        if extra_headers:
            hdr_err = validate_reserved_headers(
                extra_headers.items(),
                reserved_names=RESERVED_SOAP_TRANSPORT_HEADER_NAMES,
            )
            if hdr_err is not None:
                return Result.fail(HttpTransportFailure(error=hdr_err, is_retryable=False))

        initial_res = build_soap_envelope_bytes(
            service_namespace=service_namespace,
            operation_name=operation_name,
            body_fields=body_fields,
            body_elements=body_elements,
            custom_headers=custom_headers,
            soap_version=self._soap_version,
            ws_security=self._ws_security,
        )
        if initial_res.is_err:
            return Result.fail(
                HttpTransportFailure(error=initial_res.unwrap_err(), is_retryable=False)
            )

        def _build_fresh_envelope() -> bytes:
            rebuilt = build_soap_envelope_bytes(
                service_namespace=service_namespace,
                operation_name=operation_name,
                body_fields=body_fields,
                body_elements=body_elements,
                custom_headers=custom_headers,
                soap_version=self._soap_version,
                ws_security=self._ws_security,
            )
            return rebuilt.unwrap()

        headers: dict[str, str] = {
            k: v
            for k, v in (extra_headers or {}).items()
            if k.lower() not in ("content-type", "soapaction")
        }
        if self._soap_version is SoapVersion.SOAP_1_1:
            headers["Content-Type"] = "text/xml; charset=utf-8"
            headers["SOAPAction"] = f'"{soap_action or operation_name}"'
        else:
            action_part = f'; action="{soap_action}"' if soap_action else ""
            headers["Content-Type"] = f"application/soap+xml; charset=utf-8{action_part}"

        resp_res = await self._http.request(
            "POST",
            endpoint_url,
            headers=headers,
            content_factory=_build_fresh_envelope if self._ws_security is not None else None,
            content=None if self._ws_security is not None else initial_res.unwrap(),
        )
        if resp_res.is_err:
            err = resp_res.unwrap_err()
            return Result.fail(
                HttpTransportFailure(error=err, is_retryable=is_retryable_transport_error(err))
            )

        snapshot = resp_res.unwrap()
        scrubbed_snippet = scrub_xml_secrets(snapshot.text)[:4096]
        raw_resp_payload: JsonDict = {"raw_body": scrubbed_snippet}

        if 300 <= snapshot.status_code < 400:
            location = next(
                (v for k, v in snapshot.headers.items() if k.lower() == "location" and v.strip()),
                None,
            )
            if location:
                raw_resp_payload["redirect_location"] = scrub_string_value(location)
            return Result.fail(
                HttpTransportFailure(
                    error=UpstreamFailureError(
                        code="SOAP_REDIRECT_BLOCKED",
                        message=f"SOAP endpoint returned HTTP {snapshot.status_code} redirect.",
                        remediation_hint="Configure direct SOAP endpoint URL without redirects.",
                    ),
                    http_status_code=snapshot.status_code,
                    response_payload_json=raw_resp_payload,
                    is_retryable=False,
                )
            )

        parsed = _parse_soap_envelope_internal(
            snapshot.body_bytes,
            status_code=snapshot.status_code,
            headers=snapshot.headers,
            max_response_bytes=self._max_response_bytes,
        )
        if parsed.is_err:
            parse_err, soap_fault = parsed.unwrap_err()
            if snapshot.status_code >= 400 and isinstance(parse_err, MalformedSoapPayloadError):
                soap_http_err = _build_soap_http_error(
                    status_code=snapshot.status_code,
                    headers=snapshot.headers,
                    target_url=endpoint_url,
                    message=(f"SOAP gateway returned HTTP {snapshot.status_code} non-SOAP body."),
                    remediation_hint="Inspect upstream SOAP proxy/gateway health and response payload.",
                    retry_after_seconds=snapshot.retry_after_seconds,
                )
                return Result.fail(
                    HttpTransportFailure(
                        error=soap_http_err,
                        http_status_code=snapshot.status_code,
                        response_payload_json=raw_resp_payload,
                        is_retryable=bool(soap_http_err.retryable),
                        retry_after_seconds=soap_http_err.retry_after_seconds,
                    )
                )
            fault_retryable = bool(parse_err.retryable) if soap_fault is not None else False
            effective_retry_after = (
                (
                    parse_err.retry_after_seconds
                    if parse_err.retry_after_seconds is not None
                    else snapshot.retry_after_seconds
                )
                if fault_retryable
                else None
            )
            return Result.fail(
                HttpTransportFailure(
                    error=parse_err,
                    http_status_code=snapshot.status_code,
                    response_payload_json=raw_resp_payload,
                    is_retryable=fault_retryable,
                    retry_after_seconds=effective_retry_after,
                )
            )

        if not (200 <= snapshot.status_code < 300):
            soap_http_err = _build_soap_http_error(
                status_code=snapshot.status_code,
                headers=snapshot.headers,
                target_url=endpoint_url,
                message=f"SOAP endpoint returned HTTP {snapshot.status_code}.",
                remediation_hint="Inspect vendor SOAP gateway status and response body.",
                retry_after_seconds=snapshot.retry_after_seconds,
            )
            return Result.fail(
                HttpTransportFailure(
                    error=soap_http_err,
                    http_status_code=snapshot.status_code,
                    response_payload_json={
                        "soap_body_xml": scrub_xml_secrets(parsed.unwrap().body_xml)[:4096]
                    },
                    is_retryable=bool(soap_http_err.retryable),
                    retry_after_seconds=soap_http_err.retry_after_seconds,
                )
            )
        return Result.ok(parsed.unwrap())
