"""Options, JWKS parsing, and RFC 7519 JWT claim extraction helpers."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import UTC, datetime

import jwt
from jwt.algorithms import AllowedPublicKeys

from authz.domain import ActorType, TokenClaims, TrustedIssuerDTO
from security import SsrfPolicy
from seedwork import AuthenticationError, DomainError, Result

RSA_ALGORITHMS: tuple[str, ...] = ("RS256", "RS384", "RS512")
EC_ALGORITHMS: tuple[str, ...] = ("ES256", "ES384", "ES512")
ALLOWED_ALGORITHMS: tuple[str, ...] = RSA_ALGORITHMS + EC_ALGORITHMS
ALLOWED_ALGORITHMS_SET: frozenset[str] = frozenset(ALLOWED_ALGORITHMS)
MFA_AMR_VALUES: frozenset[str] = frozenset({"mfa", "otp", "hwk", "fido", "webauthn", "sms", "swk"})
MAX_LEEWAY_SECONDS = 300.0


@dataclass(frozen=True)
class OidcTokenVerifierOptions:
    """Validated fail-closed configuration for OidcJwksTokenVerifierAdapter."""

    jwks_ttl_seconds: float = 300.0
    jwks_refresh_cooldown_seconds: float = 30.0
    fetch_failure_backoff_seconds: float = 5.0
    http_timeout_seconds: float = 5.0
    leeway_seconds: float = 30.0
    ssrf_policy: SsrfPolicy = field(default_factory=SsrfPolicy)
    max_discovery_response_bytes: int = 64 * 1024
    max_jwks_response_bytes: int = 256 * 1024
    max_jwks_keys: int = 128
    max_token_bytes: int = 16 * 1024
    max_cached_issuers: int = 256

    def __post_init__(self) -> None:
        for name, val in (
            ("jwks_ttl_seconds", self.jwks_ttl_seconds),
            ("jwks_refresh_cooldown_seconds", self.jwks_refresh_cooldown_seconds),
            ("fetch_failure_backoff_seconds", self.fetch_failure_backoff_seconds),
            ("http_timeout_seconds", self.http_timeout_seconds),
        ):
            if not math.isfinite(val) or val <= 0.0:
                raise ValueError(f"{name} must be finite and positive")
        if (
            not math.isfinite(self.leeway_seconds)
            or self.leeway_seconds < 0.0
            or self.leeway_seconds > MAX_LEEWAY_SECONDS
        ):
            raise ValueError(f"leeway_seconds must be finite and in [0, {MAX_LEEWAY_SECONDS}]")
        for int_name, int_val in (
            ("max_discovery_response_bytes", self.max_discovery_response_bytes),
            ("max_jwks_response_bytes", self.max_jwks_response_bytes),
            ("max_jwks_keys", self.max_jwks_keys),
            ("max_token_bytes", self.max_token_bytes),
            ("max_cached_issuers", self.max_cached_issuers),
        ):
            if isinstance(int_val, bool) or int_val <= 0:
                raise ValueError(f"{int_name} must be a positive integer")


@dataclass(frozen=True)
class ParsedJwk:
    key: AllowedPublicKeys
    kty: str
    alg: str | None = None

    def allowed_algorithms(self) -> tuple[str, ...]:
        if self.alg is not None:
            return (self.alg,)
        if self.kty == "RSA":
            return RSA_ALGORITHMS
        if self.kty == "EC":
            return EC_ALGORITHMS
        return ()


@dataclass(frozen=True)
class CachedJwksEntry:
    keys_by_kid: dict[str, ParsedJwk]
    kidless_keys: tuple[ParsedJwk, ...]
    fetched_at: float


def parse_str_tuple(raw: object) -> tuple[str, ...]:
    if isinstance(raw, str):
        return tuple(part for part in raw.split() if part)
    if isinstance(raw, list):
        return tuple(str(item).strip() for item in raw if isinstance(item, str) and item.strip())
    return ()


def parse_audiences(raw: object) -> tuple[str, ...]:
    if isinstance(raw, str) and raw.strip():
        return (raw.strip(),)
    if isinstance(raw, list):
        return tuple(item.strip() for item in raw if isinstance(item, str) and item.strip())
    return ()


def parse_mfa_verified(payload: dict[str, object]) -> bool:
    amr = payload.get("amr")
    if isinstance(amr, list):
        for item in amr:
            if isinstance(item, str) and item.strip().lower() in MFA_AMR_VALUES:
                return True
    acr = payload.get("acr")
    return isinstance(acr, str) and "mfa" in acr.lower()


def parse_actor_type(payload: dict[str, object]) -> ActorType:
    raw = payload.get("actor_type")
    if isinstance(raw, str):
        upper = raw.strip().upper()
        if upper == ActorType.MACHINE.value:
            return ActorType.MACHINE
        if upper == ActorType.SERVICE_ACCOUNT.value:
            return ActorType.SERVICE_ACCOUNT
    gty = payload.get("gty")
    if isinstance(gty, str) and gty.strip().lower() == "client-credentials":
        return ActorType.MACHINE
    return ActorType.HUMAN


def extract_public_keys_from_jwks(
    raw_body: object, *, max_keys: int
) -> tuple[dict[str, ParsedJwk], tuple[ParsedJwk, ...]]:
    if not isinstance(raw_body, dict):
        return {}, ()
    raw_keys = raw_body.get("keys")
    if not isinstance(raw_keys, list):
        return {}, ()
    keys_by_kid: dict[str, ParsedJwk] = {}
    kidless: list[ParsedJwk] = []
    for entry in raw_keys[:max_keys]:
        if not isinstance(entry, dict):
            continue
        kty_raw = entry.get("kty")
        if not isinstance(kty_raw, str) or kty_raw not in ("RSA", "EC"):
            continue
        use_raw = entry.get("use")
        if use_raw is not None and use_raw != "sig":
            continue
        key_ops = entry.get("key_ops")
        if key_ops is not None and (not isinstance(key_ops, list) or "verify" not in key_ops):
            continue
        jwk_alg_raw = entry.get("alg")
        jwk_alg: str | None = None
        if jwk_alg_raw is not None:
            if not isinstance(jwk_alg_raw, str) or jwk_alg_raw not in ALLOWED_ALGORITHMS_SET:
                continue
            if kty_raw == "RSA" and jwk_alg_raw not in RSA_ALGORITHMS:
                continue
            if kty_raw == "EC" and jwk_alg_raw not in EC_ALGORITHMS:
                continue
            jwk_alg = jwk_alg_raw
        try:
            jwk_obj = jwt.PyJWK.from_dict(entry)
        except (jwt.PyJWKError, ValueError, TypeError):
            continue
        parsed = ParsedJwk(key=jwk_obj.key, kty=kty_raw, alg=jwk_alg)
        kid_raw = entry.get("kid")
        if isinstance(kid_raw, str) and kid_raw.strip():
            keys_by_kid[kid_raw] = parsed
        else:
            kidless.append(parsed)
    return keys_by_kid, tuple(kidless)


def validate_and_build_token_claims(
    *,
    payload: dict[str, object],
    trusted: TrustedIssuerDTO,
    now_epoch: float,
    leeway_seconds: float,
) -> Result[TokenClaims, DomainError]:
    """Validate aud/azp/sub/exp/iat claims on a cryptographically verified JWT payload."""
    # Strict RFC 7519 / RFC 8725 audience validation (never conflate azp with aud).
    audiences = parse_audiences(payload.get("aud"))
    azp_raw = payload.get("azp")
    azp = str(azp_raw).strip() if isinstance(azp_raw, str) and azp_raw.strip() else None
    if not any(a in set(trusted.allowed_audiences) for a in audiences):
        return Result.fail(
            AuthenticationError(
                code="DENIED_UNAUTHENTICATED",
                message="JWT 'aud' claim does not match allowed cell audiences.",
                remediation_hint="Request a token targeting the configured Integrena API audience.",
            )
        )
    if trusted.allowed_azp and (azp is None or azp not in set(trusted.allowed_azp)):
        return Result.fail(
            AuthenticationError(
                code="DENIED_UNAUTHENTICATED",
                message="JWT 'azp' authorized party is missing or not allowed.",
                remediation_hint="Use an authorized OIDC client application.",
            )
        )

    sub_raw = payload.get("sub")
    if not isinstance(sub_raw, str) or not sub_raw.strip():
        return Result.fail(
            AuthenticationError(
                code="DENIED_UNAUTHENTICATED",
                message="JWT missing non-empty 'sub' claim.",
                remediation_hint="Configure IdP to include subject ('sub') claim.",
            )
        )

    exp_raw = payload.get("exp")
    iat_raw = payload.get("iat")
    if (
        not isinstance(exp_raw, (int, float))
        or isinstance(exp_raw, bool)
        or not math.isfinite(float(exp_raw))
    ):
        return Result.fail(
            AuthenticationError(
                code="DENIED_UNAUTHENTICATED",
                message="JWT missing finite numeric 'exp' claim.",
                remediation_hint="Configure IdP to include standard JWT expiration.",
            )
        )
    if (
        not isinstance(iat_raw, (int, float))
        or isinstance(iat_raw, bool)
        or not math.isfinite(float(iat_raw))
    ):
        return Result.fail(
            AuthenticationError(
                code="DENIED_UNAUTHENTICATED",
                message="JWT missing finite numeric 'iat' claim (required for revocation).",
                remediation_hint="Configure IdP to emit standard RFC 7519 'iat' claim.",
            )
        )
    issued_ts = float(iat_raw)
    if issued_ts > (now_epoch + leeway_seconds):
        return Result.fail(
            AuthenticationError(
                code="DENIED_UNAUTHENTICATED",
                message="JWT 'iat' claim is in the future beyond permitted leeway.",
                remediation_hint="Check clock synchronization between IdP and cell host.",
            )
        )

    try:
        expires_at = datetime.fromtimestamp(float(exp_raw), tz=UTC)
        issued_at = datetime.fromtimestamp(issued_ts, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return Result.fail(
            AuthenticationError(
                code="DENIED_UNAUTHENTICATED",
                message="JWT 'exp' or 'iat' timestamp is out of valid UTC datetime range.",
                remediation_hint="Configure IdP to emit standard Unix epoch seconds for 'exp' and 'iat'.",
            )
        )

    def _opt_str(key: str) -> str | None:
        raw = payload.get(key)
        return str(raw).strip() if isinstance(raw, str) and raw.strip() else None

    tenant_raw = payload.get("tenant_id") or payload.get("org_id")
    tenant_id = (
        str(tenant_raw).strip() if isinstance(tenant_raw, str) and tenant_raw.strip() else None
    )

    return Result.ok(
        TokenClaims(
            subject=sub_raw.strip(),
            issuer=str(payload["iss"]).strip(),
            audiences=audiences,
            expires_at=expires_at,
            issued_at=issued_at,
            jti=_opt_str("jti"),
            email=_opt_str("email"),
            email_verified=bool(
                payload.get("email_verified") is True or payload.get("emailVerified") is True
            ),
            display_name=_opt_str("name"),
            actor_type=parse_actor_type(payload),
            mfa_verified=parse_mfa_verified(payload),
            token_scopes=parse_str_tuple(payload.get("scope"))
            or parse_str_tuple(payload.get("scp")),
            roles=parse_str_tuple(payload.get("roles")),
            bound_org_unit_id=_opt_str("org_unit_id"),
            azp=azp,
            tenant_id=tenant_id,
        )
    )
