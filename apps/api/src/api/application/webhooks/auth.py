"""Perimeter authentication verification strategies for inbound webhook endpoints."""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType

import structlog

from secret_store import SecretProviderPort
from security import HmacSha256Verifier
from seedwork import AuthenticationError, DomainError, Result, TransientError
from webhooks import VerificationStrategy, WebhookEndpoint

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class _AuthVerificationContext:
    endpoint: WebhookEndpoint
    raw_body: bytes
    norm_headers: Mapping[str, str]
    now: datetime
    secret_provider: SecretProviderPort | None
    hmac_verifier: HmacSha256Verifier
    peer_ip: str | None
    trusted_proxy_cidrs: tuple[str, ...]


type _AuthStrategyVerifier = Callable[[_AuthVerificationContext], Result[str | None, DomainError]]


def is_ip_in_trusted_cidrs(peer_ip: str | None, trusted_proxy_cidrs: tuple[str, ...]) -> bool:
    """Return True when ``peer_ip`` falls within any configured trusted ingress proxy CIDR."""
    if not peer_ip or not trusted_proxy_cidrs:
        return False
    try:
        addr = ipaddress.ip_address(peer_ip.strip())
    except ValueError:
        return False
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        addr = addr.ipv4_mapped
    for raw_cidr in trusted_proxy_cidrs:
        try:
            net = ipaddress.ip_network(raw_cidr.strip(), strict=False)
        except ValueError:
            logger.error("invalid_trusted_proxy_cidr", cidr=raw_cidr)
            continue
        if addr.version == net.version and addr in net:
            return True
    return False


def _resolve_endpoint_secrets(
    endpoint: WebhookEndpoint,
    secret_provider: SecretProviderPort | None,
) -> Result[tuple[str, ...], DomainError]:
    secret_refs = [
        ref
        for ref in (endpoint.primary_secret_ref, endpoint.secondary_secret_ref)
        if ref is not None and ref.strip()
    ]
    if not secret_refs:
        return Result.fail(
            TransientError(
                code="WEBHOOK_SECRET_NOT_CONFIGURED",
                message=f"Endpoint '{endpoint.endpoint_slug}' has no verification secret_ref configured.",
                remediation_hint="Configure primary_secret_ref on this WebhookEndpoint.",
            )
        )
    if secret_provider is None:
        return Result.fail(
            TransientError(
                code="WEBHOOK_SECRET_STORE_UNAVAILABLE",
                message="SecretProviderPort is not configured to verify inbound webhook credentials.",
                remediation_hint="Mount secrets via SecretProviderPort.",
            )
        )
    resolved_secrets: list[str] = []
    for ref in secret_refs:
        s_res = secret_provider.get_secret(ref)
        if s_res.is_ok:
            val = s_res.unwrap().strip()
            if val:
                resolved_secrets.append(val)
        else:
            err = s_res.unwrap_err()
            logger.error(
                "webhook_secret_lookup_failed",
                endpoint_slug=endpoint.endpoint_slug,
                secret_ref=ref,
                error_code=err.code,
            )
    if not resolved_secrets:
        return Result.fail(
            TransientError(
                code="WEBHOOK_SECRET_MISSING",
                message="Configured webhook verification secret(s) are currently unavailable.",
                remediation_hint="Provision the referenced secret key in secret_store.",
            )
        )
    return Result.ok(tuple(resolved_secrets))


def _verify_mtls(ctx: _AuthVerificationContext) -> Result[str | None, DomainError]:
    if not is_ip_in_trusted_cidrs(ctx.peer_ip, ctx.trusted_proxy_cidrs):
        return Result.fail(
            AuthenticationError(
                code="UNTRUSTED_MTLS_PROXY",
                message="Direct TCP peer is not in trusted_proxy_cidrs for mTLS header termination.",
                remediation_hint="Route mTLS traffic through a configured trusted ingress proxy CIDR.",
            )
        )
    verify_hdr = (
        (
            ctx.norm_headers.get("x-ssl-client-verify")
            or ctx.norm_headers.get("x-client-cert-verify")
            or ""
        )
        .strip()
        .upper()
    )
    if verify_hdr != "SUCCESS":
        return Result.fail(
            AuthenticationError(
                code="MTLS_CLIENT_VERIFY_FAILED",
                message="mTLS ingress proxy did not assert X-SSL-Client-Verify: SUCCESS.",
                remediation_hint="Configure ingress proxy to verify client certificates and forward X-SSL-Client-Verify.",
            )
        )
    cert_subject = (
        ctx.norm_headers.get("x-client-cert-subject")
        or ctx.norm_headers.get("x-ssl-client-s-dn")
        or ""
    ).strip()
    expected_subject = (ctx.endpoint.allowed_mtls_subject or "").strip()
    if not cert_subject or not expected_subject:
        return Result.fail(
            AuthenticationError(
                code="MISSING_CLIENT_CERTIFICATE",
                message="mTLS client certificate identity header or endpoint allowlist is missing.",
                remediation_hint="Configure allowed_mtls_subject and forward X-Client-Cert-Subject from proxy.",
            )
        )
    if not hmac.compare_digest(cert_subject, expected_subject):
        return Result.fail(
            AuthenticationError(
                code="MTLS_SUBJECT_MISMATCH",
                message="Presented mTLS client certificate subject does not match endpoint allowlist.",
                remediation_hint="Verify the partner client certificate DN against allowed_mtls_subject.",
            )
        )
    return Result.ok(None)


def _verify_hmac_sha256(ctx: _AuthVerificationContext) -> Result[str | None, DomainError]:
    secrets_res = _resolve_endpoint_secrets(ctx.endpoint, ctx.secret_provider)
    if secrets_res.is_err:
        return Result.fail(secrets_res.unwrap_err())
    sig_header = ctx.norm_headers.get("x-integrena-signature") or ctx.norm_headers.get(
        "x-webhook-signature"
    )
    ts_header = ctx.norm_headers.get("x-integrena-timestamp") or ctx.norm_headers.get(
        "x-webhook-timestamp"
    )
    if not sig_header or not ts_header:
        return Result.fail(
            AuthenticationError(
                code="INVALID_WEBHOOK_SIGNATURE",
                message="Missing X-Integrena-Signature or X-Integrena-Timestamp header.",
                remediation_hint="Sign '{timestamp}.{raw_body}' with HMAC-SHA256 and send both headers.",
            )
        )
    try:
        ts_unix = int(ts_header.strip())
    except ValueError:
        return Result.fail(
            AuthenticationError(
                code="INVALID_WEBHOOK_TIMESTAMP",
                message="Webhook timestamp header must be an integer Unix epoch.",
                remediation_hint="Send integer UTC epoch seconds in X-Integrena-Timestamp.",
            )
        )
    v_res = ctx.hmac_verifier.verify(
        secret=[s.encode("utf-8") for s in secrets_res.unwrap()],
        payload=ctx.raw_body,
        timestamp_unix=ts_unix,
        provided_signature=sig_header,
        now_utc=ctx.now,
    )
    if v_res.is_err:
        return Result.fail(v_res.unwrap_err())
    body_digest = hashlib.sha256(ctx.raw_body).hexdigest()
    return Result.ok(f"hmac:{ts_unix}:{body_digest}")


def _verify_bearer_token(ctx: _AuthVerificationContext) -> Result[str | None, DomainError]:
    secrets_res = _resolve_endpoint_secrets(ctx.endpoint, ctx.secret_provider)
    if secrets_res.is_err:
        return Result.fail(secrets_res.unwrap_err())
    auth_header = (ctx.norm_headers.get("authorization") or "").strip()
    if not auth_header.lower().startswith("bearer "):
        return Result.fail(
            AuthenticationError(
                code="INVALID_WEBHOOK_BEARER_TOKEN",
                message="Missing Authorization: Bearer token header.",
                remediation_hint="Provide Authorization: Bearer <token>.",
            )
        )
    provided_token = auth_header[7:].strip()
    matched = False
    for secret_val in secrets_res.unwrap():
        if hmac.compare_digest(provided_token, secret_val):
            matched = True
    if matched:
        return Result.ok(None)
    return Result.fail(
        AuthenticationError(
            code="INVALID_WEBHOOK_BEARER_TOKEN",
            message="Provided webhook bearer token is invalid.",
            remediation_hint="Verify the bearer token matches the configured endpoint secret.",
        )
    )


def _verify_shared_header_secret(ctx: _AuthVerificationContext) -> Result[str | None, DomainError]:
    secrets_res = _resolve_endpoint_secrets(ctx.endpoint, ctx.secret_provider)
    if secrets_res.is_err:
        return Result.fail(secrets_res.unwrap_err())
    provided_secret = (
        ctx.norm_headers.get("x-webhook-secret") or ctx.norm_headers.get("x-api-key") or ""
    ).strip()
    if not provided_secret:
        return Result.fail(
            AuthenticationError(
                code="INVALID_WEBHOOK_SECRET",
                message="Missing X-Webhook-Secret or X-API-Key header.",
                remediation_hint="Send the shared secret in X-Webhook-Secret.",
            )
        )
    matched = False
    for secret_val in secrets_res.unwrap():
        if hmac.compare_digest(provided_secret, secret_val):
            matched = True
    if matched:
        return Result.ok(None)
    return Result.fail(
        AuthenticationError(
            code="INVALID_WEBHOOK_SECRET",
            message="Provided shared webhook secret is invalid.",
            remediation_hint="Verify X-Webhook-Secret matches the configured endpoint secret.",
        )
    )


_VERIFICATION_STRATEGIES: Mapping[VerificationStrategy, _AuthStrategyVerifier] = MappingProxyType(
    {
        VerificationStrategy.MUTUAL_TLS: _verify_mtls,
        VerificationStrategy.HMAC_SHA256: _verify_hmac_sha256,
        VerificationStrategy.BEARER_TOKEN: _verify_bearer_token,
        VerificationStrategy.SHARED_HEADER_SECRET: _verify_shared_header_secret,
    }
)


def verify_endpoint_auth(
    *,
    endpoint: WebhookEndpoint,
    raw_body: bytes,
    headers: Mapping[str, str],
    now: datetime,
    secret_provider: SecretProviderPort | None,
    hmac_verifier: HmacSha256Verifier,
    peer_ip: str | None = None,
    trusted_proxy_cidrs: tuple[str, ...] = (),
) -> Result[str | None, DomainError]:
    """Verify perimeter authentication using primary secret with zero-downtime secondary fallback.

    Returns an optional deterministic replay-deduplication key (e.g. for HMAC requests).
    """
    ctx = _AuthVerificationContext(
        endpoint=endpoint,
        raw_body=raw_body,
        norm_headers={k.lower(): v for k, v in headers.items()},
        now=now,
        secret_provider=secret_provider,
        hmac_verifier=hmac_verifier,
        peer_ip=peer_ip,
        trusted_proxy_cidrs=trusted_proxy_cidrs,
    )
    verifier = _VERIFICATION_STRATEGIES[endpoint.verification_strategy]
    return verifier(ctx)
