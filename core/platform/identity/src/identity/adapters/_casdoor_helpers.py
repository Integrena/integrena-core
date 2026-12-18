"""Casdoor Management API constants, collision-safe username helper, and envelope parser."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from enum import StrEnum

import structlog

from identity.domain import DEFAULT_GLOBAL_ORGANIZATION
from security import scrub_string_value
from seedwork import DomainError, JsonDict, Result, UpstreamFailureError

logger = structlog.get_logger(__name__)

_SAFE_USERNAME_RE = re.compile(r"[^a-zA-Z0-9._-]+")
_SAFE_REALM_SLUG_RE = re.compile(r"[^a-z0-9_]+")
_DEFAULT_MAX_RESPONSE_BYTES = 1_048_576  # 1 MiB
DEFAULT_CASDOOR_APPLICATION = "app-integrena-web"


class CasdoorEndpoint(StrEnum):
    """Casdoor REST Management API endpoint paths."""

    ADD_USER = "/api/add-user"
    GET_USER = "/api/get-user"
    UPDATE_USER = "/api/update-user"
    DELETE_USER = "/api/delete-user"
    ADD_ORGANIZATION = "/api/add-organization"
    GET_ORGANIZATION = "/api/get-organization"
    ADD_PROVIDER = "/api/add-provider"
    GET_PROVIDER = "/api/get-provider"


@dataclass(frozen=True, kw_only=True)
class CasdoorAdminOptions:
    """Casdoor Management config separating internal ``admin_endpoint`` from ``public_issuer_url``."""

    admin_endpoint: str
    public_issuer_url: str
    client_id: str
    client_secret: str
    default_organization: str = DEFAULT_GLOBAL_ORGANIZATION
    default_application: str = DEFAULT_CASDOOR_APPLICATION
    allow_private_ips: bool = False
    allow_http: bool = False
    timeout_seconds: float = 10.0
    max_response_bytes: int = _DEFAULT_MAX_RESPONSE_BYTES


def derive_casdoor_username(email: str) -> str:
    """Derive a collision-resistant Casdoor username by appending a canonical email SHA-256 suffix."""
    clean = email.strip().lower()
    digest_suffix = hashlib.sha256(clean.encode("utf-8")).hexdigest()[:8]
    local = clean.replace("@", "_")
    sanitized = _SAFE_USERNAME_RE.sub("_", local).strip("_") or "user"
    prefix = sanitized[: 64 - 9]
    return f"{prefix}_{digest_suffix}"


def normalize_realm_slug(slug: str) -> str:
    """Normalize a tenant slug into an underscore-safe Casdoor organization suffix."""
    return _SAFE_REALM_SLUG_RE.sub("_", slug.strip().lower()).strip("_")


def build_sso_provider_payload(
    *,
    realm_name: str,
    display_name: str,
    protocol_is_saml: bool,
    client_id: str | None,
    client_secret: str | None,
    metadata_url: str | None,
    issuer_url: str | None,
) -> JsonDict:
    """Build Casdoor ``/api/add-provider`` payload for an enterprise organization."""
    return {
        "owner": realm_name,
        "name": f"sso_{realm_name}",
        "displayName": f"{display_name.strip() or realm_name} SSO",
        "category": "SAML" if protocol_is_saml else "OAuth",
        "type": "SAML" if protocol_is_saml else "Custom",
        "clientId": client_id or "",
        "clientSecret": client_secret or "",
        "metadata": metadata_url or "",
        "customAuthUrl": issuer_url or "",
    }


def decode_casdoor_envelope(raw_bytes: bytes, *, endpoint: str) -> Result[JsonDict, DomainError]:
    """Parse and scrub a Casdoor JSON response envelope."""
    try:
        decoded = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        logger.error("casdoor_invalid_json", endpoint=endpoint)
        return Result.fail(
            UpstreamFailureError(
                code="CASDOOR_INVALID_JSON",
                message=f"Casdoor malformed JSON for {endpoint}.",
            )
        )
    if not isinstance(decoded, dict):
        return Result.fail(
            UpstreamFailureError(
                code="CASDOOR_INVALID_PAYLOAD",
                message=f"Casdoor returned non-object response for {endpoint}.",
            )
        )
    if decoded.get("status") == "error":
        err_msg = scrub_string_value(str(decoded.get("msg") or "Unknown Casdoor API error"))
        logger.error("casdoor_api_error", endpoint=endpoint, msg=err_msg)
        return Result.fail(
            UpstreamFailureError(
                code="CASDOOR_API_ERROR",
                message=err_msg,
                details={"endpoint": endpoint},
            )
        )
    return Result.ok(decoded)


__all__ = [
    "DEFAULT_CASDOOR_APPLICATION",
    "CasdoorAdminOptions",
    "CasdoorEndpoint",
    "build_sso_provider_payload",
    "decode_casdoor_envelope",
    "derive_casdoor_username",
    "normalize_realm_slug",
]
