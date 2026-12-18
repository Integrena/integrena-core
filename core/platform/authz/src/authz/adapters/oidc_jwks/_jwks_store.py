"""Bounded LRU JWKS cache with singleflight discovery/rotation cooldowns."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import Callable

import httpx

from authz.adapters.oidc_jwks._parsing import (
    CachedJwksEntry,
    OidcTokenVerifierOptions,
    ParsedJwk,
    extract_public_keys_from_jwks,
)
from authz.adapters.oidc_jwks._ssrf_http import fetch_oidc_json_bounded
from authz.domain import TrustedIssuerDTO
from security import AsyncHostResolverPort, HostResolverPort
from seedwork import AuthenticationError, DomainError, Result, TransientError


class OidcJwksKeyCache:
    """Thread/async-safe bounded JWKS cache with discovery validation and refresh cooldowns."""

    def __init__(
        self,
        *,
        options: OidcTokenVerifierOptions,
        http_client: httpx.AsyncClient,
        resolver: AsyncHostResolverPort | HostResolverPort | None,
        clock: Callable[[], float],
    ) -> None:
        self._options = options
        self._http_client = http_client
        self._resolver = resolver
        self._clock = clock
        self._jwks_cache: OrderedDict[str, CachedJwksEntry] = OrderedDict()
        self._issuer_locks: OrderedDict[str, asyncio.Lock] = OrderedDict()
        self._last_forced_refresh: dict[str, float] = {}
        self._last_fetch_failure: dict[str, float] = {}

    def invalidate_issuer(self, issuer_url: str) -> None:
        key = issuer_url.strip()
        self._jwks_cache.pop(key, None)
        self._last_forced_refresh.pop(key, None)
        self._last_fetch_failure.pop(key, None)

    def _lock_for(self, issuer_key: str) -> asyncio.Lock:
        lock = self._issuer_locks.get(issuer_key)
        if lock is not None:
            self._issuer_locks.move_to_end(issuer_key)
            return lock
        lock = asyncio.Lock()
        self._issuer_locks[issuer_key] = lock
        while len(self._issuer_locks) > self._options.max_cached_issuers:
            oldest_key, oldest_lock = next(iter(self._issuer_locks.items()))
            if oldest_lock.locked():
                break
            self._issuer_locks.pop(oldest_key, None)
            self._last_forced_refresh.pop(oldest_key, None)
            self._last_fetch_failure.pop(oldest_key, None)
        return lock

    async def _fetch_jwks_locked(
        self, issuer: TrustedIssuerDTO
    ) -> Result[CachedJwksEntry, DomainError]:
        jwks_url = issuer.jwks_uri
        if not jwks_url:
            discovery_url = f"{issuer.issuer_url.rstrip('/')}/.well-known/openid-configuration"
            disc_res = await fetch_oidc_json_bounded(
                http_client=self._http_client,
                ssrf_policy=self._options.ssrf_policy,
                resolver=self._resolver,
                url=discovery_url,
                issuer=issuer,
                max_bytes=self._options.max_discovery_response_bytes,
                label="discovery",
            )
            if disc_res.is_err:
                return Result.fail(disc_res.unwrap_err())
            disc_body = disc_res.unwrap()
            if not isinstance(disc_body, dict) or not isinstance(disc_body.get("jwks_uri"), str):
                return Result.fail(
                    TransientError(
                        code="OIDC_JWKS_UNAVAILABLE",
                        message="OIDC discovery document missing string 'jwks_uri'.",
                        remediation_hint="Configure INTEGRENA_OIDC_JWKS_URI explicitly.",
                    )
                )
            # OIDC Discovery 1.0 §4.3: discovery `issuer` is REQUIRED and MUST match issuer_url exactly.
            disc_issuer = disc_body.get("issuer")
            if not isinstance(disc_issuer, str) or disc_issuer.strip() != issuer.issuer_url.strip():
                return Result.fail(
                    TransientError(
                        code="OIDC_JWKS_UNAVAILABLE",
                        message="OIDC discovery 'issuer' is missing or does not match configured issuer_url.",
                        remediation_hint="Verify INTEGRENA_OIDC_ISSUER_URL matches IdP metadata exactly.",
                    )
                )
            jwks_url = str(disc_body["jwks_uri"]).strip()

        jwks_res = await fetch_oidc_json_bounded(
            http_client=self._http_client,
            ssrf_policy=self._options.ssrf_policy,
            resolver=self._resolver,
            url=jwks_url,
            issuer=issuer,
            max_bytes=self._options.max_jwks_response_bytes,
            label="jwks",
        )
        if jwks_res.is_err:
            return Result.fail(jwks_res.unwrap_err())

        keys_by_kid, kidless_keys = extract_public_keys_from_jwks(
            jwks_res.unwrap(), max_keys=self._options.max_jwks_keys
        )
        if not keys_by_kid and not kidless_keys:
            return Result.fail(
                TransientError(
                    code="OIDC_JWKS_EMPTY",
                    message="OIDC JWKS endpoint returned zero usable RSA/EC signing keys.",
                    remediation_hint="Verify IdP JWKS response contains valid RSA/EC signing keys.",
                )
            )
        issuer_key = issuer.issuer_url.strip()
        cached = CachedJwksEntry(
            keys_by_kid=keys_by_kid,
            kidless_keys=kidless_keys,
            fetched_at=self._clock(),
        )
        self._jwks_cache[issuer_key] = cached
        self._jwks_cache.move_to_end(issuer_key)
        while len(self._jwks_cache) > self._options.max_cached_issuers:
            self._jwks_cache.popitem(last=False)
        return Result.ok(cached)

    def _check_fetch_failure_backoff(self, issuer_key: str, now: float) -> DomainError | None:
        last_fail = self._last_fetch_failure.get(issuer_key)
        if (
            last_fail is not None
            and (now - last_fail) < self._options.fetch_failure_backoff_seconds
        ):
            return TransientError(
                code="OIDC_JWKS_UNAVAILABLE",
                message="OIDC JWKS refresh is backing off after recent fetch failure.",
                remediation_hint="Retry shortly after IdP connectivity recovers.",
            )
        return None

    async def _fetch_and_select_locked(
        self,
        *,
        issuer: TrustedIssuerDTO,
        issuer_key: str,
        kid: str | None,
        record_cooldown: bool,
    ) -> Result[ParsedJwk, DomainError]:
        fetched = await self._fetch_jwks_locked(issuer)
        if fetched.is_err:
            self._last_fetch_failure[issuer_key] = self._clock()
            return Result.fail(fetched.unwrap_err())
        if record_cooldown:
            self._last_forced_refresh[issuer_key] = self._clock()
        self._last_fetch_failure.pop(issuer_key, None)
        selected = self.select_key(fetched.unwrap(), kid)
        if selected is None:
            return Result.fail(
                AuthenticationError(
                    code="OIDC_UNKNOWN_KID",
                    message=f"No JWKS signing key matched kid '{kid or ''}'.",
                    remediation_hint="Verify IdP key rotation and token signing key ID.",
                )
            )
        return Result.ok(selected)

    async def resolve_signing_key(
        self, issuer: TrustedIssuerDTO, kid: str | None
    ) -> Result[ParsedJwk, DomainError]:
        issuer_key = issuer.issuer_url.strip()
        now = self._clock()
        entry = self._jwks_cache.get(issuer_key)
        is_fresh = entry is not None and (now - entry.fetched_at) < self._options.jwks_ttl_seconds
        if is_fresh and entry is not None:
            key = self.select_key(entry, kid)
            if key is not None:
                return Result.ok(key)

        async with self._lock_for(issuer_key):
            now = self._clock()
            entry = self._jwks_cache.get(issuer_key)
            is_fresh = (
                entry is not None and (now - entry.fetched_at) < self._options.jwks_ttl_seconds
            )
            if is_fresh and entry is not None:
                existing = self.select_key(entry, kid)
                if existing is not None:
                    return Result.ok(existing)
            backoff_err = self._check_fetch_failure_backoff(issuer_key, now)
            if backoff_err is not None:
                return Result.fail(backoff_err)
            if is_fresh:
                last_forced = self._last_forced_refresh.get(issuer_key)
                if (
                    last_forced is not None
                    and (now - last_forced) < self._options.jwks_refresh_cooldown_seconds
                ):
                    return Result.fail(
                        AuthenticationError(
                            code="OIDC_UNKNOWN_KID",
                            message="Token signing key not found during JWKS refresh cooldown.",
                            remediation_hint="Retry after JWKS refresh cooldown or re-authenticate.",
                        )
                    )
            return await self._fetch_and_select_locked(
                issuer=issuer, issuer_key=issuer_key, kid=kid, record_cooldown=is_fresh
            )

    async def refresh_signing_key_after_mismatch(
        self, issuer: TrustedIssuerDTO, kid: str | None
    ) -> Result[ParsedJwk, DomainError]:
        """Singleflight rotation refresh after signature/algorithm mismatch with cooldown protection."""
        issuer_key = issuer.issuer_url.strip()
        async with self._lock_for(issuer_key):
            now = self._clock()
            backoff_err = self._check_fetch_failure_backoff(issuer_key, now)
            if backoff_err is not None:
                return Result.fail(backoff_err)
            last_forced = self._last_forced_refresh.get(issuer_key)
            if (
                last_forced is not None
                and (now - last_forced) < self._options.jwks_refresh_cooldown_seconds
            ):
                entry = self._jwks_cache.get(issuer_key)
                if entry is not None:
                    existing = self.select_key(entry, kid)
                    if existing is not None:
                        return Result.ok(existing)
                return Result.fail(
                    AuthenticationError(
                        code="OIDC_INVALID_SIGNATURE",
                        message="Token signing key not found during JWKS refresh cooldown.",
                        remediation_hint="Retry after JWKS refresh cooldown or re-authenticate.",
                    )
                )
            return await self._fetch_and_select_locked(
                issuer=issuer, issuer_key=issuer_key, kid=kid, record_cooldown=True
            )

    @staticmethod
    def select_key(entry: CachedJwksEntry, kid: str | None) -> ParsedJwk | None:
        if kid:
            return entry.keys_by_kid.get(kid)
        total = len(entry.keys_by_kid) + len(entry.kidless_keys)
        if total == 1:
            if entry.kidless_keys:
                return entry.kidless_keys[0]
            return next(iter(entry.keys_by_kid.values()))
        return None
