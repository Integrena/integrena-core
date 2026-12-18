"""Shared outbound HTTP and broker connection authentication resolvers (fail-closed)."""

from __future__ import annotations

import base64
import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Protocol

from connections.domain import ConnectionAuthType
from http_client.oauth2 import (
    DistributedOAuth2Config,
    OAuth2TokenManagerPort,
    parse_oauth2_secret_config,
)
from security import scrub_string_value
from seedwork import (
    DomainError,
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
                    TransientError(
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


class BrokerSaslMechanism(StrEnum):
    """Supported SASL authentication mechanisms for external broker connections."""

    PLAIN = "PLAIN"
    SCRAM_SHA_256 = "SCRAM-SHA-256"
    SCRAM_SHA_512 = "SCRAM-SHA-512"
    OAUTHBEARER = "OAUTHBEARER"


_SUPPORTED_BROKER_SASL_MECHANISMS: frozenset[str] = frozenset(m.value for m in BrokerSaslMechanism)
_BROKER_AUTH_TYPES: frozenset[ConnectionAuthType] = frozenset(
    {
        ConnectionAuthType.NONE,
        ConnectionAuthType.MTLS,
        ConnectionAuthType.SASL_PLAINTEXT,
        ConnectionAuthType.SASL_SSL,
    }
)


@dataclass(frozen=True)
class ResolvedBrokerAuth:
    """Resolved broker authentication credentials and trusted TLS paths (zero secrets in repr)."""

    auth_type: ConnectionAuthType
    sasl_mechanism: str | None = None
    username: str | None = None
    password: str | None = field(default=None, repr=False)
    oauth2_config: DistributedOAuth2Config | None = None
    auth_fingerprint: str | None = field(default=None, repr=False)
    ca_file: str | None = None
    cert_file: str | None = None
    key_file: str | None = None


def _safe_resolve_in_root(
    *,
    connection_id: str,
    root: Path,
    candidate: Path,
    label: str,
) -> Result[Path, DomainError]:
    try:
        resolved = candidate.resolve()
    except (OSError, RuntimeError):
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_CONFIG",
                message=(
                    f"Broker connection '{connection_id}' {label} contains an unresolvable symlink loop."
                ),
                remediation_hint="Mount valid non-cyclic certificate files inside INTEGRENA_MTLS_DIR.",
            )
        )
    if not resolved.is_relative_to(root):
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_CONFIG",
                message=f"Broker connection '{connection_id}' {label} escapes INTEGRENA_MTLS_DIR.",
                remediation_hint="Mount certificate files strictly inside INTEGRENA_MTLS_DIR.",
            )
        )
    return Result.ok(resolved)


def _resolve_jailed_ca_candidate(
    *,
    connection_id: str,
    root: Path,
    candidate_ca: Path,
) -> Result[tuple[str, bytes] | None, DomainError]:
    if not candidate_ca.exists() and not candidate_ca.is_symlink():
        return Result.ok(None)
    resolved_res = _safe_resolve_in_root(
        connection_id=connection_id,
        root=root,
        candidate=candidate_ca,
        label="ca.crt",
    )
    if resolved_res.is_err:
        return Result.fail(resolved_res.unwrap_err())
    resolved_ca = resolved_res.unwrap()
    if not resolved_ca.is_file():
        return Result.fail(
            TransientError(
                code="MTLS_BUNDLE_UNAVAILABLE",
                message=f"Broker connection '{connection_id}' ca.crt is not a readable regular file.",
                remediation_hint="Verify ca.crt symlink and file permissions in INTEGRENA_MTLS_DIR.",
            )
        )
    try:
        ca_bytes = resolved_ca.read_bytes()
    except OSError:
        return Result.fail(
            TransientError(
                code="MTLS_BUNDLE_UNAVAILABLE",
                message=f"Broker connection '{connection_id}' ca.crt could not be read.",
                remediation_hint="Verify ca.crt file permissions in INTEGRENA_MTLS_DIR.",
            )
        )
    # Return stable symlink path under root for K8s ..data atomic rotation + bytes for digest.
    return Result.ok((str(candidate_ca), ca_bytes))


def _resolve_jailed_mtls_bundle(
    *,
    connection_id: str,
    mtls_dir: Path | None,
    mtls_cert_path: str | None,
) -> Result[tuple[str | None, str, str, str], DomainError]:
    raw_rel: str | None = None
    if mtls_cert_path is not None and mtls_cert_path.strip():
        raw_rel = mtls_cert_path.strip()
        if (
            _HEADER_CONTROL_CHAR_RE.search(raw_rel)
            or raw_rel.startswith("/")
            or "\\" in raw_rel
            or any(seg in ("", ".", "..") for seg in raw_rel.split("/"))
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=(
                        f"Broker connection '{connection_id}' mtls_cert_path must be a relative path "
                        "inside INTEGRENA_MTLS_DIR."
                    ),
                    remediation_hint=(
                        "Provide a clean relative certificate file or subdirectory path under "
                        "INTEGRENA_MTLS_DIR (e.g. 'client.crt' or 'partner-a/client.crt')."
                    ),
                )
            )
    if mtls_dir is None or not mtls_dir.is_dir():
        return Result.fail(
            TransientError(
                code="MTLS_BUNDLE_UNAVAILABLE",
                message=(
                    f"Broker connection '{connection_id}' requires mTLS but INTEGRENA_MTLS_DIR "
                    "is not mounted."
                ),
                remediation_hint="Mount INTEGRENA_MTLS_DIR containing client.crt and client.key.",
            )
        )
    try:
        root = mtls_dir.resolve()
    except (OSError, RuntimeError):
        return Result.fail(
            TransientError(
                code="MTLS_BUNDLE_UNAVAILABLE",
                message=f"Broker connection '{connection_id}' INTEGRENA_MTLS_DIR could not be resolved.",
                remediation_hint="Verify INTEGRENA_MTLS_DIR mount path.",
            )
        )
    candidate_raw = root
    candidate_resolved = root
    if raw_rel is not None:
        candidate_raw = root / raw_rel
        cand_res = _safe_resolve_in_root(
            connection_id=connection_id,
            root=root,
            candidate=candidate_raw,
            label="mtls_cert_path",
        )
        if cand_res.is_err:
            return Result.fail(cand_res.unwrap_err())
        candidate_resolved = cand_res.unwrap()

    if raw_rel is not None and not candidate_resolved.is_dir():
        cert_raw = candidate_raw
        if cert_raw.suffix.lower() == ".key":
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=(
                        f"Broker connection '{connection_id}' mtls_cert_path must reference a "
                        "certificate file or directory, not a '.key' private key file."
                    ),
                    remediation_hint=(
                        "Specify the certificate PEM path (e.g. 'client.crt') or bundle directory."
                    ),
                )
            )
        sibling_key = cert_raw.with_suffix(".key")
        key_raw = (
            sibling_key
            if sibling_key.exists() or sibling_key.is_symlink()
            else cert_raw.parent / "client.key"
        )
        ca_candidates = (cert_raw.parent / "ca.crt", root / "ca.crt")
    else:
        cert_raw = candidate_raw / "client.crt"
        key_raw = candidate_raw / "client.key"
        ca_candidates = (candidate_raw / "ca.crt", root / "ca.crt")

    cert_res = _safe_resolve_in_root(
        connection_id=connection_id,
        root=root,
        candidate=cert_raw,
        label="mTLS certificate",
    )
    if cert_res.is_err:
        return Result.fail(cert_res.unwrap_err())
    key_res = _safe_resolve_in_root(
        connection_id=connection_id,
        root=root,
        candidate=key_raw,
        label="mTLS private key",
    )
    if key_res.is_err:
        return Result.fail(key_res.unwrap_err())
    cert_file = cert_res.unwrap()
    key_file = key_res.unwrap()
    if cert_file == key_file:
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_CONFIG",
                message=(
                    f"Broker connection '{connection_id}' mTLS certificate and private key "
                    "resolved to the same file."
                ),
                remediation_hint="Mount distinct client.crt and client.key files in INTEGRENA_MTLS_DIR.",
            )
        )
    if not cert_file.is_file() or not key_file.is_file():
        return Result.fail(
            TransientError(
                code="MTLS_BUNDLE_UNAVAILABLE",
                message=(
                    f"Broker connection '{connection_id}' requires mTLS but client certificate/key "
                    "files were not found in INTEGRENA_MTLS_DIR."
                ),
                remediation_hint="Mount client.crt and client.key in INTEGRENA_MTLS_DIR.",
            )
        )

    try:
        cert_bytes = cert_file.read_bytes()
        key_bytes = key_file.read_bytes()
    except OSError:
        return Result.fail(
            TransientError(
                code="MTLS_BUNDLE_UNAVAILABLE",
                message=(
                    f"Broker connection '{connection_id}' mTLS certificate/key files could not be read."
                ),
                remediation_hint="Verify file permissions in INTEGRENA_MTLS_DIR.",
            )
        )

    resolved_ca_path: str | None = None
    ca_bytes = b""
    seen_ca: set[Path] = set()
    for ca_cand in ca_candidates:
        if ca_cand in seen_ca:
            continue
        seen_ca.add(ca_cand)
        ca_res = _resolve_jailed_ca_candidate(
            connection_id=connection_id,
            root=root,
            candidate_ca=ca_cand,
        )
        if ca_res.is_err:
            return Result.fail(ca_res.unwrap_err())
        ca_found = ca_res.unwrap()
        if ca_found is not None:
            resolved_ca_path, ca_bytes = ca_found
            break

    bundle_fp = hashlib.sha256(cert_bytes + b"\x00" + key_bytes + b"\x00" + ca_bytes).hexdigest()
    return Result.ok((resolved_ca_path, str(cert_raw), str(key_raw), bundle_fp))


def _resolve_trusted_ca_file(
    *,
    connection_id: str,
    mtls_dir: Path | None,
) -> Result[tuple[str, bytes] | None, DomainError]:
    if mtls_dir is None or not mtls_dir.is_dir():
        return Result.ok(None)
    try:
        root = mtls_dir.resolve()
    except (OSError, RuntimeError):
        return Result.fail(
            TransientError(
                code="MTLS_BUNDLE_UNAVAILABLE",
                message=f"Broker connection '{connection_id}' INTEGRENA_MTLS_DIR could not be resolved.",
                remediation_hint="Verify INTEGRENA_MTLS_DIR mount path.",
            )
        )
    return _resolve_jailed_ca_candidate(
        connection_id=connection_id,
        root=root,
        candidate_ca=root / "ca.crt",
    )


def _normalize_sasl_mechanism(
    raw: object, *, error_code: str, source_label: str
) -> Result[str | None, DomainError]:
    if raw is None:
        return Result.ok(None)
    if not isinstance(raw, str) or not raw.strip():
        return Result.fail(
            ValidationError(
                code=error_code,
                message=f"SASL mechanism in {source_label} must be a non-empty string.",
                remediation_hint="Use PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, or OAUTHBEARER.",
            )
        )
    normalized = raw.strip().upper()
    if normalized not in _SUPPORTED_BROKER_SASL_MECHANISMS:
        return Result.fail(
            ValidationError(
                code=error_code,
                message=f"Unsupported SASL mechanism '{normalized}' in {source_label}.",
                remediation_hint="Use PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, or OAUTHBEARER.",
            )
        )
    return Result.ok(normalized)


def resolve_broker_connection_auth(
    *,
    connection_id: str,
    auth_type: ConnectionAuthType,
    secret_ref: str | None,
    secret_provider: ConnectionSecretLookupPort | None,
    public_config_json: Mapping[str, object] | None = None,
    mtls_dir: Path | None = None,
    mtls_cert_path: str | None = None,
    allow_plaintext_brokers: bool = False,
) -> Result[ResolvedBrokerAuth, DomainError]:
    """Resolve and validate broker authentication config & credentials (fail-closed)."""
    if auth_type not in _BROKER_AUTH_TYPES:
        return Result.fail(
            ValidationError(
                code="UNSUPPORTED_BROKER_AUTH_TYPE",
                message=(f"auth_type '{auth_type.value}' is not supported for broker connections."),
                remediation_hint="Use NONE, MTLS, SASL_PLAINTEXT, or SASL_SSL for broker connections.",
            )
        )

    if auth_type is ConnectionAuthType.NONE:
        if not allow_plaintext_brokers:
            return Result.fail(
                ValidationError(
                    code="PLAINTEXT_BROKER_FORBIDDEN",
                    message=(
                        f"Broker connection '{connection_id}' uses unencrypted NONE auth, "
                        "which is forbidden outside local development."
                    ),
                    remediation_hint="Configure SASL_SSL or MTLS on external broker connections.",
                )
            )
        return Result.ok(ResolvedBrokerAuth(auth_type=ConnectionAuthType.NONE))

    if auth_type is ConnectionAuthType.MTLS:
        bundle_res = _resolve_jailed_mtls_bundle(
            connection_id=connection_id,
            mtls_dir=mtls_dir,
            mtls_cert_path=mtls_cert_path,
        )
        if bundle_res.is_err:
            return Result.fail(bundle_res.unwrap_err())
        ca_file, cert_file, key_file, bundle_fp = bundle_res.unwrap()
        return Result.ok(
            ResolvedBrokerAuth(
                auth_type=ConnectionAuthType.MTLS,
                auth_fingerprint=bundle_fp,
                ca_file=ca_file,
                cert_file=cert_file,
                key_file=key_file,
            )
        )

    if auth_type is ConnectionAuthType.SASL_PLAINTEXT and not allow_plaintext_brokers:
        return Result.fail(
            ValidationError(
                code="PLAINTEXT_BROKER_FORBIDDEN",
                message=(
                    f"Broker connection '{connection_id}' uses unencrypted SASL_PLAINTEXT, "
                    "which is forbidden outside local development."
                ),
                remediation_hint="Upgrade the broker connection auth_type to SASL_SSL.",
            )
        )

    public_mech_res = _normalize_sasl_mechanism(
        (public_config_json or {}).get("sasl_mechanism"),
        error_code="INVALID_BROKER_CONFIG",
        source_label="public_config_json.sasl_mechanism",
    )
    if public_mech_res.is_err:
        return Result.fail(public_mech_res.unwrap_err())
    public_mech = public_mech_res.unwrap()

    if not secret_ref or not secret_ref.strip():
        return Result.fail(
            ValidationError(
                code="MISSING_SECRET_REF",
                message=f"Broker auth_type '{auth_type.value}' requires a secret_ref.",
                remediation_hint="Configure secret_ref on the broker connection.",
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
    clean_ref = secret_ref.strip()
    sec_res = secret_provider.get_secret(clean_ref)
    if sec_res.is_err:
        sec_err = sec_res.unwrap_err()
        if isinstance(sec_err, NotFoundError):
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_SECRET_MISSING",
                    message=f"Unable to load broker connection secret_ref '{clean_ref}'.",
                    remediation_hint="Provision the referenced secret in mounted secret_store.",
                )
            )
        return Result.fail(sec_err)

    secret_val = sec_res.unwrap().strip()
    if not secret_val:
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_SECRET",
                message=f"Broker secret '{clean_ref}' resolved to an empty value.",
                remediation_hint="Populate non-empty SASL or OAUTHBEARER credentials in secret_store.",
            )
        )

    ca_file = None
    ca_digest: str | None = None
    if auth_type is ConnectionAuthType.SASL_SSL:
        ca_res = _resolve_trusted_ca_file(connection_id=connection_id, mtls_dir=mtls_dir)
        if ca_res.is_err:
            return Result.fail(ca_res.unwrap_err())
        ca_found = ca_res.unwrap()
        if ca_found is not None:
            ca_file, ca_raw_bytes = ca_found
            ca_digest = hashlib.sha256(ca_raw_bytes).hexdigest()

    if secret_val.startswith("{"):
        try:
            parsed: object = json.loads(secret_val)
        except ValueError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_SECRET",
                    message=(
                        f"Broker secret '{clean_ref}' is not valid JSON: "
                        f"{scrub_string_value(str(exc))}"
                    ),
                    remediation_hint=(
                        "Store {'username','password','mechanism'?} or OAUTHBEARER JSON in secret_store."
                    ),
                )
            )
        if not isinstance(parsed, dict):
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_SECRET",
                    message=f"Broker JSON secret '{clean_ref}' must be a JSON object.",
                    remediation_hint="Store a JSON object with SASL or OAUTHBEARER fields.",
                )
            )
        secret_mech_res = _normalize_sasl_mechanism(
            parsed.get("mechanism"),
            error_code="INVALID_BROKER_SECRET",
            source_label="secret.mechanism",
        )
        if secret_mech_res.is_err:
            return Result.fail(secret_mech_res.unwrap_err())
        secret_mech = secret_mech_res.unwrap()
        if secret_mech is not None and public_mech is not None and secret_mech != public_mech:
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=(
                        f"Broker SASL mechanism mismatch between secret ('{secret_mech}') and "
                        f"public_config_json ('{public_mech}')."
                    ),
                    remediation_hint="Align sasl_mechanism across connection config and secret_store.",
                )
            )
        mechanism = secret_mech or public_mech or BrokerSaslMechanism.PLAIN.value

        if mechanism == BrokerSaslMechanism.OAUTHBEARER.value:
            oauth_res = parse_oauth2_secret_config(
                connection_id=connection_id,
                raw_secret=secret_val,
            )
            if oauth_res.is_err:
                return Result.fail(
                    ValidationError(
                        code="INVALID_BROKER_SECRET",
                        message=scrub_string_value(oauth_res.unwrap_err().message),
                        remediation_hint=(
                            "Provide {'mechanism':'OAUTHBEARER','token_url','client_id','client_secret'}."
                        ),
                    )
                )
            oauth_cfg = oauth_res.unwrap()
            if oauth_cfg is None:
                return Result.fail(
                    ValidationError(
                        code="INVALID_BROKER_SECRET",
                        message=(
                            f"OAUTHBEARER broker secret '{clean_ref}' must include "
                            "'token_url', 'client_id', and 'client_secret'."
                        ),
                        remediation_hint="Provide full OAuth2 client-credentials JSON in secret_store.",
                    )
                )
            oauth_fp = hashlib.sha256(
                json.dumps(
                    {
                        "token_url": oauth_cfg.token_url,
                        "client_id": oauth_cfg.client_id,
                        "client_secret": oauth_cfg.client_secret,
                        "scope": oauth_cfg.scope,
                        "grant_type": oauth_cfg.grant_type.value,
                        "initial_refresh_token": oauth_cfg.initial_refresh_token,
                        "proactive_buffer_seconds": oauth_cfg.proactive_buffer_seconds,
                        "ca_digest": ca_digest,
                    },
                    separators=(",", ":"),
                    sort_keys=True,
                ).encode("utf-8")
            ).hexdigest()
            return Result.ok(
                ResolvedBrokerAuth(
                    auth_type=auth_type,
                    sasl_mechanism=BrokerSaslMechanism.OAUTHBEARER.value,
                    oauth2_config=oauth_cfg,
                    auth_fingerprint=oauth_fp,
                    ca_file=ca_file,
                )
            )

        raw_user = parsed.get("username")
        raw_pass = parsed.get("password")
        if (
            not isinstance(raw_user, str)
            or not isinstance(raw_pass, str)
            or not raw_user.strip()
            or not raw_pass.strip()
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_SECRET",
                    message=(
                        f"Broker SASL JSON secret '{clean_ref}' must provide non-empty string "
                        "'username' and 'password'."
                    ),
                    remediation_hint="Store {'username':'...','password':'...'} in secret_store.",
                )
            )
        if _HEADER_CONTROL_CHAR_RE.search(raw_user) or _HEADER_CONTROL_CHAR_RE.search(raw_pass):
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_SECRET",
                    message=f"Broker secret '{clean_ref}' contains disallowed control characters.",
                    remediation_hint="Remove CR/LF/NUL control characters from SASL credentials.",
                )
            )
        return Result.ok(
            ResolvedBrokerAuth(
                auth_type=auth_type,
                sasl_mechanism=mechanism,
                username=raw_user.strip(),
                password=raw_pass,
                auth_fingerprint=ca_digest,
                ca_file=ca_file,
            )
        )

    mechanism = public_mech or BrokerSaslMechanism.PLAIN.value
    if mechanism == BrokerSaslMechanism.OAUTHBEARER.value:
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_SECRET",
                message=(
                    f"Broker secret '{clean_ref}' must be JSON with token_url/client_id/client_secret "
                    "when sasl_mechanism='OAUTHBEARER'."
                ),
                remediation_hint="Store OAuth2 client-credentials JSON in secret_store.",
            )
        )
    if ":" not in secret_val:
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_SECRET",
                message=(
                    f"Broker SASL secret '{clean_ref}' must be in 'username:password' or JSON format."
                ),
                remediation_hint="Store 'username:password' or SASL JSON in secret_store.",
            )
        )
    username, password = secret_val.split(":", 1)
    if not username.strip() or not password.strip():
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_SECRET",
                message=f"Broker SASL secret '{clean_ref}' has empty username or password.",
                remediation_hint="Populate both username and password in secret_store.",
            )
        )
    if _HEADER_CONTROL_CHAR_RE.search(username) or _HEADER_CONTROL_CHAR_RE.search(password):
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_SECRET",
                message=f"Broker secret '{clean_ref}' contains disallowed control characters.",
                remediation_hint="Remove CR/LF/NUL control characters from SASL credentials.",
            )
        )
    return Result.ok(
        ResolvedBrokerAuth(
            auth_type=auth_type,
            sasl_mechanism=mechanism,
            username=username.strip(),
            password=password,
            auth_fingerprint=ca_digest,
            ca_file=ca_file,
        )
    )
