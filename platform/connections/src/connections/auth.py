"""Shared outbound HTTP connection authentication resolver (fail-closed)."""

from __future__ import annotations

import base64
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Protocol

from connections.domain import ConnectionAuthType
from http_client.oauth2 import (
    DistributedOAuth2Config,
    OAuth2TokenManagerPort,
    parse_oauth2_secret_config,
)
from seedwork import (
    DomainError,
    InternalError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
)


class ConnectionSecretLookupPort(Protocol):
    """Minimal secret-reference lookup port satisfied by SecretProviderPort."""

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]: ...


@dataclass(frozen=True)
class ResolvedConnectionAuth:
    """Resolved outbound HTTP headers and optional OAuth2 rotation context for a connection."""

    headers: Mapping[str, str] = field(
        default_factory=lambda: MappingProxyType({}),
        repr=False,
    )
    oauth2_config: DistributedOAuth2Config | None = None
    access_token: str | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.headers, MappingProxyType):
            object.__setattr__(self, "headers", MappingProxyType(dict(self.headers)))


_HEADER_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")


async def resolve_connection_auth(
    *,
    connection_id: str,
    auth_type: ConnectionAuthType,
    secret_ref: str | None,
    secret_provider: ConnectionSecretLookupPort | None,
    oauth2_token_manager: OAuth2TokenManagerPort | None = None,
    mtls_configured: bool = False,
) -> Result[ResolvedConnectionAuth, DomainError]:
    """Resolve outbound HTTP auth headers across API and Temporal workers (fail-closed).

    For ``OAUTH2_CC`` connections backed by JSON OAuth2 credentials, exchanges tokens via
    ``OAuth2TokenManagerPort`` and NEVER sends raw JSON ``client_secret`` strings
    in ``Authorization: Bearer`` headers.
    """
    if auth_type is ConnectionAuthType.NONE:
        return Result.ok(ResolvedConnectionAuth())
    if auth_type is ConnectionAuthType.MTLS:
        if not mtls_configured:
            return Result.fail(
                TransientError(
                    code="MTLS_BUNDLE_UNAVAILABLE",
                    message=(
                        f"Connection '{connection_id}' requires mTLS but no client certificate "
                        "bundle is configured."
                    ),
                    remediation_hint="Mount INTEGRENA_MTLS_DIR before connecting.",
                )
            )
        return Result.ok(ResolvedConnectionAuth())
    if not secret_ref or not secret_ref.strip():
        return Result.fail(
            ValidationError(
                code="MISSING_SECRET_REF",
                message=f"Connection auth_type '{auth_type.value}' requires a secret_ref.",
                remediation_hint="Configure secret_ref on the connection before probing or syncing.",
            )
        )
    if secret_provider is None:
        return Result.fail(
            TransientError(
                code="SECRET_STORE_UNAVAILABLE",
                message=(
                    f"SecretProviderPort is not configured to resolve secret_ref '{secret_ref}'."
                ),
                remediation_hint="Mount INTEGRENA_SECRETS_DIR so secret_ref values can be resolved.",
            )
        )
    sec_res = secret_provider.get_secret(secret_ref.strip())
    if sec_res.is_err:
        sec_err = sec_res.unwrap_err()
        if isinstance(sec_err, NotFoundError):
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_SECRET_MISSING",
                    message=f"Unable to load connection secret_ref '{secret_ref.strip()}'.",
                    remediation_hint="Provision the referenced secret in mounted secret_store.",
                )
            )
        return Result.fail(sec_err)
    secret_val = sec_res.unwrap().strip()
    if not secret_val:
        return Result.fail(
            ValidationError(
                code="EMPTY_CONNECTION_SECRET",
                message=f"Secret '{secret_ref.strip()}' resolved to an empty value.",
                remediation_hint="Populate a non-empty credential in mounted secret_store.",
            )
        )
    if auth_type in (
        ConnectionAuthType.API_KEY,
        ConnectionAuthType.BEARER_TOKEN,
        ConnectionAuthType.HMAC,
    ) and _HEADER_CONTROL_CHAR_RE.search(secret_val):
        return Result.fail(
            ValidationError(
                code="INVALID_CONNECTION_SECRET_CHARACTERS",
                message=f"Secret '{secret_ref.strip()}' contains disallowed control characters.",
                remediation_hint="Remove CR/LF or control characters from the secret file.",
            )
        )
    if auth_type is ConnectionAuthType.API_KEY:
        return Result.ok(ResolvedConnectionAuth(headers={"X-API-Key": secret_val}))
    if auth_type is ConnectionAuthType.BEARER_TOKEN:
        return Result.ok(ResolvedConnectionAuth(headers={"Authorization": f"Bearer {secret_val}"}))
    if auth_type is ConnectionAuthType.BASIC:
        basic_pair = secret_val
        if secret_val.startswith("{"):
            try:
                parsed_basic = json.loads(secret_val)
            except ValueError:
                parsed_basic = None
            if (
                not isinstance(parsed_basic, dict)
                or not isinstance(parsed_basic.get("username"), str)
                or not isinstance(parsed_basic.get("password"), str)
            ):
                return Result.fail(
                    ValidationError(
                        code="INVALID_BASIC_SECRET",
                        message="JSON BASIC auth secret must provide string 'username' and 'password'.",
                        remediation_hint=(
                            "Store 'username:password' or {'username':'...','password':'...'} "
                            "in secret_store."
                        ),
                    )
                )
            basic_pair = f"{parsed_basic['username']}:{parsed_basic['password']}"
        elif ":" not in basic_pair:
            return Result.fail(
                ValidationError(
                    code="INVALID_BASIC_SECRET",
                    message="BASIC auth secret must be in 'username:password' or JSON format.",
                    remediation_hint="Store 'username:password' in secret_store.",
                )
            )
        encoded = base64.b64encode(basic_pair.encode("utf-8")).decode("ascii")
        return Result.ok(ResolvedConnectionAuth(headers={"Authorization": f"Basic {encoded}"}))
    if auth_type is ConnectionAuthType.HMAC:
        return Result.ok(ResolvedConnectionAuth(headers={"X-Integrena-Auth-Key": secret_val}))
    if auth_type is ConnectionAuthType.OAUTH2_CC:
        cfg_res = parse_oauth2_secret_config(
            connection_id=connection_id,
            raw_secret=secret_val,
        )
        if cfg_res.is_err:
            return Result.fail(cfg_res.unwrap_err())
        oauth2_cfg = cfg_res.unwrap()
        if oauth2_cfg is not None:
            if oauth2_token_manager is None:
                return Result.fail(
                    InternalError(
                        code="OAUTH2_TOKEN_MANAGER_UNAVAILABLE",
                        message=(
                            "DistributedOAuth2TokenManager is not configured for OAuth2 "
                            f"connection '{connection_id}'."
                        ),
                        remediation_hint=(
                            "Configure INTEGRENA_TOKEN_CIPHER_KEY or oauth2_token_cipher_key "
                            "secret so API and workers can exchange OAuth2 credentials."
                        ),
                    )
                )
            tok_res = await oauth2_token_manager.get_valid_token(oauth2_cfg)
            if tok_res.is_err:
                return Result.fail(tok_res.unwrap_err())
            tok = tok_res.unwrap()
            if (
                _HEADER_CONTROL_CHAR_RE.search(tok.token_type)
                or _HEADER_CONTROL_CHAR_RE.search(tok.access_token)
                or len(tok.token_type) > 32
            ):
                return Result.fail(
                    ValidationError(
                        code="INVALID_OAUTH2_TOKEN_HEADER",
                        message=(
                            "OAuth2 token contains forbidden control characters or "
                            "an oversized token_type."
                        ),
                        remediation_hint="Verify the identity provider token response format.",
                    )
                )
            return Result.ok(
                ResolvedConnectionAuth(
                    headers={"Authorization": f"{tok.token_type} {tok.access_token}"},
                    oauth2_config=oauth2_cfg,
                    access_token=tok.access_token,
                )
            )
        if _HEADER_CONTROL_CHAR_RE.search(secret_val):
            return Result.fail(
                ValidationError(
                    code="INVALID_CONNECTION_SECRET_CHARACTERS",
                    message=(
                        f"Secret '{secret_ref.strip()}' contains disallowed control characters."
                    ),
                    remediation_hint="Remove CR/LF or control characters from the secret file.",
                )
            )
        return Result.ok(ResolvedConnectionAuth(headers={"Authorization": f"Bearer {secret_val}"}))
    return Result.fail(
        ValidationError(
            code="UNSUPPORTED_HTTP_AUTH_TYPE",
            message=f"auth_type '{auth_type.value}' is not supported for outbound HTTP connections.",
            remediation_hint="Use NONE, API_KEY, BEARER_TOKEN, BASIC, OAUTH2_CC, HMAC, or MTLS.",
        )
    )
