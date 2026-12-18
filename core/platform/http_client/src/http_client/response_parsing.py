"""Public DRY HTTP/JSON/OData/URL validation and response-parsing helpers for connectors."""

from __future__ import annotations

import base64
import json
import re
from collections.abc import Iterable
from urllib.parse import urlparse

from http_client.error_classifier import (
    classify_http_status,
    to_domain_error,
)
from http_client.ports import HttpResponseSnapshot, HttpTransportFailure
from security import sanitize_url_for_logging, scrub_json_dict, scrub_string_value
from seedwork import (
    DomainError,
    JsonDict,
    RateLimitedError,
    TransientError,
    UpstreamFailureError,
    ValidationError,
)

RESERVED_HTTP_HEADER_NAMES: frozenset[str] = frozenset(
    {
        "authorization",
        "proxy-authorization",
        "content-type",
        "idempotency-key",
        "host",
        "content-length",
        "transfer-encoding",
    }
)
RESERVED_SOAP_CALLER_HEADER_NAMES: frozenset[str] = RESERVED_HTTP_HEADER_NAMES | frozenset(
    {"soapaction"}
)
RESERVED_SOAP_TRANSPORT_HEADER_NAMES: frozenset[str] = frozenset(
    {
        "authorization",
        "proxy-authorization",
        "content-type",
        "soapaction",
        "host",
        "content-length",
        "transfer-encoding",
    }
)
_ACK_ID_KEYS: tuple[str, ...] = (
    "requestId",
    "request_id",
    "jobId",
    "job_id",
    "transactionId",
    "transactionID",
    "ImportJobId",
    "OrderId",
    "WorkOrderId",
    "DeviceId",
    "id",
    "ID",
    "ackId",
)
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")
_XML_1_0_ILLEGAL_CTRL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f\ud800-\udfff\ufffe\uffff]")


def is_retryable_transport_error(error: DomainError) -> bool:
    """Return True for transient outbound transport/IdP errors that can be safely retried."""
    if error.retryable is not None:
        return error.retryable
    return isinstance(error, (TransientError, RateLimitedError))


def encode_inline_utf8_or_base64(raw_bytes: bytes) -> tuple[str, str]:
    """Decode strict UTF-8 or fall back explicitly to Base64 without silent replacement corruption."""
    try:
        return raw_bytes.decode("utf-8"), "utf-8"
    except UnicodeDecodeError:
        return base64.b64encode(raw_bytes).decode("ascii"), "base64"


def encode_inline_xml_safe_or_base64(raw_bytes: bytes) -> tuple[str, str]:
    """Decode XML 1.0-safe UTF-8 or fall back explicitly to Base64 so lxml never raises ValueError."""
    try:
        decoded = raw_bytes.decode("utf-8")
    except UnicodeDecodeError:
        return base64.b64encode(raw_bytes).decode("ascii"), "base64"
    if _XML_1_0_ILLEGAL_CTRL_RE.search(decoded):
        return base64.b64encode(raw_bytes).decode("ascii"), "base64"
    return decoded, "utf-8"


def validate_endpoint_url_format(url: str, *, field_name: str = "endpoint_url") -> str:
    """Validate connector base/endpoint URL syntax and port at construction time (fail-fast)."""
    stripped = url.strip().rstrip("/")
    if not stripped or _CONTROL_CHAR_RE.search(stripped):
        raise ValueError(f"{field_name} must be a non-empty URL without control characters")
    parsed = urlparse(stripped)
    _ = parsed.port  # Validates integer port in 0..65535 when present.
    if parsed.scheme.lower() not in ("https", "http"):
        raise ValueError(f"{field_name} must use http or https scheme")
    if not (parsed.hostname or "").strip():
        raise ValueError(f"{field_name} must include a hostname")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError(f"{field_name} must not embed credentials in URL userinfo")
    return stripped


def validate_reserved_headers(
    extra_headers: Iterable[tuple[str, str]],
    *,
    reserved_names: frozenset[str] = RESERVED_HTTP_HEADER_NAMES,
) -> DomainError | None:
    """Reject caller-supplied extra headers that attempt to override security/protocol headers."""
    for name, value in extra_headers:
        cleaned_name = name.strip().lower()
        if not cleaned_name or _CONTROL_CHAR_RE.search(name) or _CONTROL_CHAR_RE.search(value):
            return ValidationError(
                code="INVALID_EXTRA_HEADER",
                message=f"Extra header '{name}' is empty or contains forbidden control characters.",
                remediation_hint="Provide clean ASCII HTTP header names and values.",
            )
        if cleaned_name in reserved_names:
            return ValidationError(
                code="RESERVED_HEADER_OVERRIDE_BLOCKED",
                message=f"Extra header '{name}' cannot override reserved transport header.",
                remediation_hint="Remove reserved transport headers (Authorization, Content-Type, SOAPAction, Idempotency-Key, Host) from extra_headers.",
            )
    return None


def is_success_http_status(status_code: int) -> bool:
    """Return True strictly for RFC 9110 2xx success status codes (3xx redirects are NOT success)."""
    return 200 <= status_code < 300


def try_parse_json_dict(raw_bytes: bytes) -> JsonDict:
    """Parse HTTP JSON body into a JsonDict, preserving bounded text fallback for non-JSON bodies."""
    if not raw_bytes:
        return {}
    try:
        parsed: object = json.loads(raw_bytes.decode("utf-8", errors="replace"))
    except ValueError:
        return {"raw_text": raw_bytes.decode("utf-8", errors="replace")[:4096]}
    if isinstance(parsed, dict):
        return {str(k): v for k, v in parsed.items()}
    return {"raw_body": raw_bytes.decode("utf-8", errors="replace")[:4096]}


def extract_ack_id(resp_json: JsonDict, fallback: str) -> str:
    """Extract upstream ack/entity ID from REST or OData v2 (`{"d": {...}}`) / v4 JSON bodies."""
    candidates: list[JsonDict] = [resp_json]
    odata_d = resp_json.get("d")
    if isinstance(odata_d, dict):
        candidates.insert(0, odata_d)
    for source in candidates:
        for key in _ACK_ID_KEYS:
            val = source.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
            if isinstance(val, int) and not isinstance(val, bool):
                return str(val)
    return fallback


def build_http_status_failure(
    *,
    error_code_prefix: str,
    target_label: str,
    snapshot: HttpResponseSnapshot,
    resp_json: JsonDict,
) -> HttpTransportFailure:
    """Build a structured HttpTransportFailure for non-2xx HTTP responses (including 3xx)."""
    scrubbed_json: JsonDict = scrub_json_dict(resp_json)
    if 300 <= snapshot.status_code < 400:
        location = next(
            (v for k, v in snapshot.headers.items() if k.lower() == "location" and v.strip()),
            None,
        )
        failure_payload: JsonDict = dict(scrubbed_json)
        if location:
            failure_payload["redirect_location"] = scrub_string_value(location)
        return HttpTransportFailure(
            error=UpstreamFailureError(
                code=f"{error_code_prefix}_REDIRECT_BLOCKED",
                message=(
                    f"{target_label} returned unexpected HTTP {snapshot.status_code} redirect "
                    "(redirects are disabled for SSRF safety)."
                ),
                remediation_hint="Configure the direct final HTTPS endpoint URL without proxy redirects.",
            ),
            http_status_code=snapshot.status_code,
            response_payload_json=failure_payload,
            is_retryable=False,
        )

    classification = classify_http_status(snapshot.status_code, headers=snapshot.headers)
    if classification is None:
        raise ValueError(
            f"build_http_status_failure called with 2xx status code {snapshot.status_code}."
        )
    message = (
        f"{target_label} rejected request with HTTP {snapshot.status_code}: "
        f"{scrub_string_value(snapshot.text)[:300]}"
    )
    hint = "Inspect scrubbed response payload and downstream API logs."
    code_override = (
        f"{error_code_prefix}_HTTP_429"
        if snapshot.status_code == 429
        else f"{error_code_prefix}_HTTP_ERROR"
    )
    retry_after_override = (
        snapshot.retry_after_seconds
        if classification.retryable
        and classification.retry_after_seconds is None
        and snapshot.retry_after_seconds is not None
        else None
    )
    safe_target_url = sanitize_url_for_logging(snapshot.url) if snapshot.url else target_label
    domain_err = to_domain_error(
        classification,
        operation=target_label,
        target_url=safe_target_url,
        code_override=code_override,
        message_override=message,
        remediation_hint_override=hint,
        retry_after_override=retry_after_override,
    )
    return HttpTransportFailure(
        error=domain_err,
        http_status_code=snapshot.status_code,
        response_payload_json=scrubbed_json,
        is_retryable=bool(domain_err.retryable),
        retry_after_seconds=domain_err.retry_after_seconds,
    )
