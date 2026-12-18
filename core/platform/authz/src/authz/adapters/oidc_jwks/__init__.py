"""IdP-agnostic RFC 7519 OIDC JWKS JWT verifier (Entra ID / Okta / Keycloak) with IP-pinned SSRF protection."""

from __future__ import annotations

import time
from collections.abc import Callable

import httpx
import jwt
import structlog

from authz.adapters.oidc_jwks._jwks_store import OidcJwksKeyCache
from authz.adapters.oidc_jwks._parsing import (
    ALLOWED_ALGORITHMS,
    ALLOWED_ALGORITHMS_SET,
    OidcTokenVerifierOptions,
    ParsedJwk,
    validate_and_build_token_claims,
)
from authz.adapters.oidc_jwks._ssrf_http import OidcSsrfPinnedTransport
from authz.domain import TokenClaims, TrustedIssuerDTO
from authz.ports import GlobalAuthzCatalogPort
from security import AsyncHostResolverPort, HostResolverPort, sanitize_url_for_logging
from seedwork import AuthenticationError, DomainError, Result, TransientError

logger = structlog.get_logger(__name__)

__all__ = [
    "OidcJwksTokenVerifierAdapter",
    "OidcTokenVerifierOptions",
]


class OidcJwksTokenVerifierAdapter:
    """IdP-agnostic OIDC JWKS verifier supporting Entra ID, Okta, and Keycloak."""

    def __init__(
        self,
        *,
        catalog: GlobalAuthzCatalogPort,
        options: OidcTokenVerifierOptions | None = None,
        http_client: httpx.AsyncClient | None = None,
        resolver: AsyncHostResolverPort | HostResolverPort | None = None,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        self._catalog = catalog
        self._options = options or OidcTokenVerifierOptions()
        self._wall_clock = wall_clock
        if http_client is not None:
            self._http_client = http_client
            self._owns_client = False
        else:
            transport = OidcSsrfPinnedTransport(
                ssrf_policy=self._options.ssrf_policy,
                resolver=resolver,
            )
            self._http_client = httpx.AsyncClient(
                timeout=httpx.Timeout(self._options.http_timeout_seconds),
                transport=transport,
                follow_redirects=False,
            )
            self._owns_client = True
        self._key_cache = OidcJwksKeyCache(
            options=self._options,
            http_client=self._http_client,
            resolver=resolver,
            clock=clock,
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._http_client.aclose()

    def invalidate_issuer(self, issuer_url: str) -> None:
        """Evict cached JWKS and refresh timestamps for an issuer."""
        self._key_cache.invalidate_issuer(issuer_url)

    async def verify(self, token: str) -> Result[TokenClaims, DomainError]:
        """Verify an RFC 7519 Bearer JWT against cataloged trusted issuers with rotation retry."""
        clean_token = token.strip()
        if not clean_token:
            return Result.fail(
                AuthenticationError(
                    code="DENIED_UNAUTHENTICATED",
                    message="Bearer token is empty.",
                    remediation_hint="Provide a valid OIDC Bearer access token.",
                )
            )
        if len(clean_token.encode("utf-8")) > self._options.max_token_bytes:
            return Result.fail(
                AuthenticationError(
                    code="DENIED_UNAUTHENTICATED",
                    message="Bearer token exceeds maximum permitted size.",
                    remediation_hint="Provide a standard compact OIDC Bearer JWT.",
                )
            )

        try:
            unverified_header = jwt.get_unverified_header(clean_token)
            unverified_payload: object = jwt.decode(
                clean_token,
                options={"verify_signature": False, "verify_exp": False, "verify_aud": False},
            )
        except jwt.PyJWTError:
            return Result.fail(
                AuthenticationError(
                    code="DENIED_UNAUTHENTICATED",
                    message="Malformed JWT token.",
                    remediation_hint="Acquire a fresh RFC 7519 JWT from the configured OIDC IdP.",
                )
            )

        alg = unverified_header.get("alg")
        if not isinstance(alg, str) or alg not in ALLOWED_ALGORITHMS_SET:
            return Result.fail(
                AuthenticationError(
                    code="DENIED_UNAUTHENTICATED",
                    message=f"Unsupported JWT signing algorithm '{alg}'.",
                    remediation_hint=f"Use one of {', '.join(ALLOWED_ALGORITHMS)}.",
                )
            )

        if not isinstance(unverified_payload, dict) or not isinstance(
            unverified_payload.get("iss"), str
        ):
            return Result.fail(
                AuthenticationError(
                    code="DENIED_UNTRUSTED_ISSUER",
                    message="JWT missing string 'iss' claim.",
                    remediation_hint="Configure IdP to emit standard OIDC 'iss' claim.",
                )
            )

        raw_issuer = str(unverified_payload["iss"]).strip()
        trusted = self._catalog.get_trusted_issuer(raw_issuer)
        if trusted is None or not trusted.is_active:
            return Result.fail(
                AuthenticationError(
                    code="DENIED_UNTRUSTED_ISSUER",
                    message=f"OIDC issuer '{sanitize_url_for_logging(raw_issuer)}' is not trusted.",
                    remediation_hint="Register the IdP issuer in the trusted OIDC issuer configuration.",
                )
            )
        if not trusted.allowed_audiences:
            logger.error(
                "oidc_trusted_issuer_missing_audiences",
                issuer=sanitize_url_for_logging(raw_issuer),
            )
            return Result.fail(
                TransientError(
                    code="OIDC_JWKS_UNAVAILABLE",
                    message="OIDC verifier is misconfigured for this issuer (fail-closed).",
                    remediation_hint="Configure allowed audiences for the trusted OIDC issuer.",
                )
            )

        kid_raw = unverified_header.get("kid")
        kid = str(kid_raw) if isinstance(kid_raw, str) and kid_raw else None
        key_res = await self._key_cache.resolve_signing_key(trusted, kid)
        if key_res.is_err:
            return Result.fail(key_res.unwrap_err())

        decoded_res = await self._decode_with_rotation_retry(
            clean_token=clean_token,
            trusted=trusted,
            kid=kid,
            parsed_jwk=key_res.unwrap(),
            header_alg=alg,
        )
        if decoded_res.is_err:
            return Result.fail(decoded_res.unwrap_err())

        return validate_and_build_token_claims(
            payload=decoded_res.unwrap(),
            trusted=trusted,
            now_epoch=self._wall_clock(),
            leeway_seconds=self._options.leeway_seconds,
        )

    def _decode_once(
        self,
        *,
        clean_token: str,
        trusted: TrustedIssuerDTO,
        parsed_jwk: ParsedJwk,
        header_alg: str,
    ) -> dict[str, object] | None:
        key_algs = parsed_jwk.allowed_algorithms()
        if header_alg not in key_algs:
            raise jwt.InvalidAlgorithmError(
                f"Header alg '{header_alg}' does not match JWK allowed algorithms {key_algs}."
            )
        decode_opts: jwt.types.Options = {
            "verify_signature": True,
            "verify_exp": True,
            "verify_aud": False,
            "require": ["exp", "iat", "sub", "iss"],
        }
        decoded: object = jwt.decode(
            clean_token,
            key=parsed_jwk.key,
            algorithms=list(key_algs),
            issuer=trusted.issuer_url.strip(),
            leeway=self._options.leeway_seconds,
            options=decode_opts,
        )
        if isinstance(decoded, dict):
            return {str(k): v for k, v in decoded.items()}
        return None

    async def _decode_with_rotation_retry(
        self,
        *,
        clean_token: str,
        trusted: TrustedIssuerDTO,
        kid: str | None,
        parsed_jwk: ParsedJwk,
        header_alg: str,
    ) -> Result[dict[str, object], DomainError]:
        try:
            decoded = self._decode_once(
                clean_token=clean_token,
                trusted=trusted,
                parsed_jwk=parsed_jwk,
                header_alg=header_alg,
            )
            if decoded is not None:
                return Result.ok(decoded)
        except jwt.ExpiredSignatureError:
            return Result.fail(
                AuthenticationError(
                    code="DENIED_UNAUTHENTICATED",
                    message="JWT token has expired.",
                    remediation_hint="Refresh the access token with the OIDC IdP.",
                )
            )
        except (jwt.InvalidSignatureError, jwt.InvalidKeyError, jwt.InvalidAlgorithmError):
            refreshed = await self._key_cache.refresh_signing_key_after_mismatch(trusted, kid)
            if refreshed.is_err:
                return Result.fail(refreshed.unwrap_err())
            try:
                retried = self._decode_once(
                    clean_token=clean_token,
                    trusted=trusted,
                    parsed_jwk=refreshed.unwrap(),
                    header_alg=header_alg,
                )
                if retried is not None:
                    return Result.ok(retried)
            except jwt.PyJWTError:
                return Result.fail(
                    AuthenticationError(
                        code="DENIED_UNAUTHENTICATED",
                        message="JWT signature verification failed after JWKS key refresh.",
                        remediation_hint="Re-authenticate with the OIDC IdP.",
                    )
                )
        except jwt.PyJWTError as exc:
            return Result.fail(
                AuthenticationError(
                    code="DENIED_UNAUTHENTICATED",
                    message=f"JWT validation failed: {exc}",
                    remediation_hint="Provide a valid, unexpired OIDC Bearer token.",
                )
            )
        return Result.fail(
            AuthenticationError(
                code="DENIED_UNAUTHENTICATED",
                message="JWT payload was not a JSON object.",
                remediation_hint="Provide a standard RFC 7519 JWT.",
            )
        )
