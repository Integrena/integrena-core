"""Linear-time O(N) secret & credential scrubbing for headers, JSON payloads, DSNs, and XML."""

from __future__ import annotations

import itertools
import re
from collections.abc import Mapping

from integrena_canonical import JsonDict, JsonValue

REDACTED_VALUE = "[REDACTED]"
MAX_SCRUB_DEPTH = 32
MAX_DEPTH_PLACEHOLDER = "[MAX_DEPTH_EXCEEDED]"

_CAMEL_BOUNDARY_RE = re.compile(r"([a-z0-9])([A-Z])")
_ACRONYM_BOUNDARY_RE = re.compile(r"([A-Z]+)([A-Z][a-z])")
_NON_ALNUM_SPLIT_RE = re.compile(r"[^a-z0-9]+")

# Benign metadata field names that happen to include words like "token", "key", or "secret".
_SAFE_KEY_ALLOWLIST: frozenset[str] = frozenset(
    {
        "token_count",
        "token_type",
        "next_page_token",
        "page_token",
        "pagination_token",
        "continuation_token",
        "max_tokens",
        "prompt_tokens",
        "completion_tokens",
        "total_tokens",
        "password_policy",
        "password_min_length",
        "secret_version",
        "secret_name",
        "key_id",
        "hes_endpoint_key",
        "idempotency_key",
        "external_dedup_key",
        "external_key",
        "partition_key",
        "routing_key",
    }
)

_SENSITIVE_SINGLE_TOKENS: frozenset[str] = frozenset(
    {
        "authorization",
        "apikey",
        "apikeys",
        "secret",
        "secrets",
        "password",
        "passwords",
        "passwd",
        "pwd",
        "passphrase",
        "token",
        "tokens",
        "jwt",
        "bearer",
        "privatekey",
        "clientsecret",
        "accesskey",
        "sessionid",
        "cookie",
        "cookies",
        "credential",
        "credentials",
        "signature",
    }
)

_SENSITIVE_TOKEN_PAIRS: frozenset[tuple[str, str]] = frozenset(
    {
        ("api", "key"),
        ("private", "key"),
        ("client", "secret"),
        ("access", "key"),
        ("session", "id"),
        ("set", "cookie"),
        ("proxy", "authorization"),
        ("signing", "key"),
        ("encryption", "key"),
        ("master", "key"),
        ("auth", "header"),
    }
)

_PEM_BEGIN_MARKER = "-----BEGIN "
_PEM_END_MARKER = "-----END "
_PEM_DASHES = "-----"
_PEM_LABEL_RE = re.compile(r"\A(?:[A-Z0-9]+ )*PRIVATE KEY\Z")
_INLINE_AUTH_SCHEME_RE = re.compile(
    r"\b(Bearer|Basic)\s+[A-Za-z0-9._~+/=-]{8,}",
    re.IGNORECASE,
)
# General RFC 3986 scheme userinfo matcher (http, https, postgresql, sftp, amqps, rediss, etc.).
_URL_USERINFO_RE = re.compile(
    r"([a-z][a-z0-9+.-]*://)([^/@\s:]+:[^/@\s]+)@",
    re.IGNORECASE,
)

# Linear-time possessive XML attribute matcher delegating sensitivity directly to is_sensitive_key().
_XML_ATTR_RE = re.compile(
    r"(?P<prefix>\b(?P<attr>(?:[A-Za-z_][A-Za-z0-9_.-]*+:)?[A-Za-z_][A-Za-z0-9_.-]*+)\s*+=\s*+)"
    r"(?P<quote>[\"'])(?P<val>[^\"']*+)(?P=quote)",
)

# Linear-time single-pass XML tag tokenizer for O(N) element body redaction (zero ReDoS).
_XML_TAG_TOKEN_RE = re.compile(
    r"<(?P<closing>/?)(?P<tag>(?:[A-Za-z_][A-Za-z0-9_.-]*+:)?[A-Za-z_][A-Za-z0-9_.-]*+)"
    r"(?P<rest>(?:[^/>]|/(?!>))*+)(?P<self_close>/?)>"
)


def _tokenize_key(key: str) -> tuple[str, ...]:
    step1 = _ACRONYM_BOUNDARY_RE.sub(r"\1_\2", key.strip())
    step2 = _CAMEL_BOUNDARY_RE.sub(r"\1_\2", step1)
    return tuple(part for part in _NON_ALNUM_SPLIT_RE.split(step2.lower()) if part)


def is_sensitive_key(key: str) -> bool:
    """Return True if a header, JSON field, or XML tag/attribute name indicates secret material."""
    tokens = _tokenize_key(key)
    if not tokens:
        return False
    normalized = "_".join(tokens)
    if normalized in _SAFE_KEY_ALLOWLIST:
        return False
    if any(token in _SENSITIVE_SINGLE_TOKENS for token in tokens):
        return True
    return any(pair in _SENSITIVE_TOKEN_PAIRS for pair in itertools.pairwise(tokens))


def _scrub_pem_private_keys_linear(value: str) -> str:
    """Strictly O(N) PEM private key block redactor immune to ReDoS on repeated unclosed headers."""
    if _PEM_BEGIN_MARKER not in value:
        return value
    out: list[str] = []
    pos = 0
    length = len(value)
    while pos < length:
        begin_idx = value.find(_PEM_BEGIN_MARKER, pos)
        if begin_idx == -1:
            out.append(value[pos:])
            break
        label_start = begin_idx + len(_PEM_BEGIN_MARKER)
        dash_idx = value.find(_PEM_DASHES, label_start)
        if dash_idx == -1:
            out.append(value[pos:])
            break
        label = value[label_start:dash_idx]
        header_end = dash_idx + len(_PEM_DASHES)
        if not _PEM_LABEL_RE.fullmatch(label):
            out.append(value[pos:header_end])
            pos = header_end
            continue
        end_marker = f"{_PEM_END_MARKER}{label}{_PEM_DASHES}"
        end_idx = value.find(end_marker, header_end)
        next_begin_idx = value.find(_PEM_BEGIN_MARKER, header_end)
        if end_idx == -1 or (next_begin_idx != -1 and next_begin_idx < end_idx):
            # Unclosed PEM header before EOF or before another BEGIN header: advance linearly.
            out.append(value[pos:header_end])
            pos = header_end
            continue
        out.append(value[pos:begin_idx])
        out.append(REDACTED_VALUE)
        pos = end_idx + len(end_marker)
    return "".join(out)


def scrub_string_value(value: str) -> str:
    """Redact inline PEM private keys, Bearer/Basic tokens, and URL/DSN userinfo credentials."""
    redacted = _scrub_pem_private_keys_linear(value)
    redacted = _INLINE_AUTH_SCHEME_RE.sub(rf"\1 {REDACTED_VALUE}", redacted)
    redacted = _URL_USERINFO_RE.sub(rf"\1{REDACTED_VALUE}@", redacted)
    return redacted


def scrub_headers(headers: Mapping[str, str]) -> dict[str, str]:
    """Return a copy of HTTP headers with all authentication/secret headers and values redacted."""
    return {
        k: REDACTED_VALUE if is_sensitive_key(k) else scrub_string_value(v)
        for k, v in headers.items()
    }


def _scrub_json_value(
    value: JsonValue | Mapping[str, JsonValue] | tuple[JsonValue, ...],
    *,
    depth: int,
) -> JsonValue:
    if depth >= MAX_SCRUB_DEPTH:
        return MAX_DEPTH_PLACEHOLDER
    if isinstance(value, Mapping):
        return _scrub_mapping(value, depth=depth + 1)
    if isinstance(value, (list, tuple)):
        return [_scrub_json_value(item, depth=depth + 1) for item in value]
    if isinstance(value, str):
        return scrub_string_value(value)
    return value


def _scrub_mapping(payload: Mapping[str, JsonValue], *, depth: int) -> JsonDict:
    scrubbed: JsonDict = {}
    for key, value in payload.items():
        if is_sensitive_key(key):
            scrubbed[key] = REDACTED_VALUE
        else:
            scrubbed[key] = _scrub_json_value(value, depth=depth)
    return scrubbed


def scrub_json_dict(payload: Mapping[str, JsonValue]) -> JsonDict:
    """Recursively redact sensitive keys and inline secrets inside a JSON object."""
    return _scrub_mapping(payload, depth=0)


def _xml_local_name(tag: str) -> str:
    return tag.split(":", 1)[1] if ":" in tag else tag


def _scrub_xml_elements_linear(xml_text: str) -> str:
    """Single-pass O(N) XML element scrubber preserving self-closing tags and avoiding ReDoS."""
    out: list[str] = []
    pos = 0
    redacting_stack: list[str] = []
    for m in _XML_TAG_TOKEN_RE.finditer(xml_text):
        start, end = m.span()
        if not redacting_stack:
            out.append(xml_text[pos:start])
        tag_lower = m.group("tag").lower()
        is_closing = bool(m.group("closing"))
        is_self_closing = bool(m.group("self_close"))
        if is_closing:
            if redacting_stack and redacting_stack[-1] == tag_lower:
                redacting_stack.pop()
                if not redacting_stack:
                    out.append(REDACTED_VALUE)
                    out.append(m.group(0))
            elif not redacting_stack:
                out.append(m.group(0))
        elif is_self_closing:
            if not redacting_stack:
                out.append(m.group(0))
        else:
            if redacting_stack:
                if redacting_stack[-1] == tag_lower:
                    redacting_stack.append(tag_lower)
            elif is_sensitive_key(_xml_local_name(m.group("tag"))):
                out.append(m.group(0))
                redacting_stack.append(tag_lower)
            else:
                out.append(m.group(0))
        pos = end
    if redacting_stack:
        out.append(REDACTED_VALUE)
    else:
        out.append(xml_text[pos:])
    return "".join(out)


def scrub_xml_secrets(xml_text: str) -> str:
    """Redact WS-Security/MultiSpeak XML secret elements, attributes, and inline credentials."""
    redacted = _XML_ATTR_RE.sub(
        lambda m: (
            f"{m.group('prefix')}{m.group('quote')}{REDACTED_VALUE}{m.group('quote')}"
            if is_sensitive_key(_xml_local_name(m.group("attr")))
            else m.group(0)
        ),
        xml_text,
    )
    redacted = _scrub_xml_elements_linear(redacted)
    return scrub_string_value(redacted)
