"""IdP-agnostic RFC 7519 OIDC JWKS JWT verifier (Entra ID / Okta / Keycloak) with IP-pinned SSRF protection."""

from __future__ import annotations

import asyncio
import json
import math
import ssl
import time
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from urllib.parse import urlparse

import httpcore
import httpx
import jwt
import structlog
from jwt.algorithms import AllowedPublicKeys

from authz.domain import ActorType, TokenClaims, TrustedIssuerDTO
from authz.ports import GlobalAuthzCatalogPort
from canonical import DomainError, Result
from security import (
    AsyncHostResolverPort,
    HostResolverPort,
    SsrfPolicy,
    sanitize_url_for_logging,
    scrub_string_value,
    validate_target_url_async,
)

logger = structlog.get_logger(__name__)

_RSA_ALGORITHMS: tuple[str, ...] = ("RS256", "RS384", "RS512")
_EC_ALGORITHMS: tuple[str, ...] = ("ES256", "ES384", "ES512")
_ALLOWED_ALGORITHMS: tuple[str, ...] = _RSA_ALGORITHMS + _EC_ALGORITHMS
_ALLOWED_ALGORITHMS_SET: frozenset[str] = frozenset(_ALLOWED_ALGORITHMS)
_MFA_AMR_VALUES: frozenset[str] = frozenset({"mfa", "otp", "hwk", "fido", "webauthn", "sms", "swk"})
_MAX_LEEWAY_SECONDS = 300.0

_SocketOption = (
    tuple[int, int, int] | tuple[int, int, bytes | bytearray] | tuple[int, int, None, int]
)


class _OidcSsrfError(Exception):
    def __init__(self, domain_error: DomainError) -> None:
        super().__init__(domain_error.message)
        self.domain_error = domain_error


class _OidcResponseTooLargeError(Exception):
    def __init__(self, max_bytes: int) -> None:
        super().__init__(f"OIDC HTTP response exceeded ceiling of {max_bytes} bytes")
        self.max_bytes = max_bytes


class _OidcSsrfPinnedBackend(httpcore.AsyncNetworkBackend):
    """DNS-rebinding-proof httpcore backend pinning TCP connects to SSRF-validated IPs."""

    def __init__(
        self,
        *,
        ssrf_policy: SsrfPolicy,
        resolver: AsyncHostResolverPort | HostResolverPort | None = None,
    ) -> None:
        self._ssrf_policy = ssrf_policy
        self._resolver = resolver
        self._inner = httpcore.AnyIOBackend()

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,  # noqa: ASYNC109  # Required by httpcore.AsyncNetworkBackend LSP signature
        local_address: str | None = None,
        socket_options: Iterable[_SocketOption] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        bracketed = f"[{host}]" if ":" in host and not host.startswith("[") else host
        probe_url = f"https://{bracketed}:{port}"
        res = await validate_target_url_async(
            probe_url,
            policy=self._ssrf_policy,
            resolver=self._resolver,
        )
        if res.is_err:
            raise _OidcSsrfError(res.unwrap_err())
        last_exc: Exception | None = None
        for resolved_ip in res.unwrap().resolved_ips:
            try:
                return await self._inner.connect_tcp(
                    str(resolved_ip),
                    port,
                    timeout=timeout,
                    local_address=local_address,
                    socket_options=socket_options,
                )
            except (httpcore.ConnectError, httpcore.ConnectTimeout, OSError) as exc:
                last_exc = exc
        if last_exc is not None:
            raise last_exc
        raise httpcore.ConnectError(f"Unable to connect to validated IP for '{host}'")

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,  # noqa: ASYNC109  # Required by httpcore.AsyncNetworkBackend LSP signature
        socket_options: Iterable[_SocketOption] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        _ = (path, timeout, socket_options)
        raise _OidcSsrfError(
            DomainError(
                code="SSRF_BLOCKED",
                message="Unix domain sockets are forbidden for OIDC JWKS fetches.",
                remediation_hint="Use HTTPS TCP endpoints exclusively.",
            )
        )

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


class _OidcCoreStream(httpx.AsyncByteStream):
    def __init__(self, core_response: httpcore.Response) -> None:
        self._core_response = core_response

    async def __aiter__(self) -> AsyncIterator[bytes]:
        async for chunk in self._core_response.aiter_stream():
            yield chunk

    async def aclose(self) -> None:
        await self._core_response.aclose()


class _OidcSsrfPinnedTransport(httpx.AsyncBaseTransport):
    """Fail-closed IP-pinned httpx transport for OIDC discovery & JWKS endpoints."""

    def __init__(
        self,
        *,
        ssrf_policy: SsrfPolicy,
        resolver: AsyncHostResolverPort | HostResolverPort | None = None,
    ) -> None:
        self._ssrf_policy = ssrf_policy
        ssl_ctx = ssl.create_default_context(purpose=ssl.Purpose.SERVER_AUTH)
        ssl_ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ssl_ctx.check_hostname = True
        ssl_ctx.verify_mode = ssl.CERT_REQUIRED
        backend = _OidcSsrfPinnedBackend(ssrf_policy=ssrf_policy, resolver=resolver)
        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=ssl_ctx,
            network_backend=backend,
            max_connections=32,
            max_keepalive_connections=8,
            keepalive_expiry=5.0,
        )

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        allowed_schemes = ("https", "http") if self._ssrf_policy.allow_http else ("https",)
        if request.url.scheme.lower() not in allowed_schemes:
            raise _OidcSsrfError(
                DomainError(
                    code="SSRF_BLOCKED",
                    message=f"OIDC URL scheme '{request.url.scheme}' is not permitted.",
                    remediation_hint="Configure HTTPS OIDC issuer and JWKS URLs.",
                )
            )
        core_req = httpcore.Request(
            method=request.method,
            url=httpcore.URL(
                scheme=request.url.raw_scheme,
                host=request.url.raw_host,
                port=request.url.port,
                target=request.url.raw_path,
            ),
            headers=request.headers.raw,
            content=request.stream,
            extensions=request.extensions,
        )
        core_resp = await self._pool.handle_async_request(core_req)
        return httpx.Response(
            status_code=core_resp.status,
            headers=core_resp.headers,
            stream=_OidcCoreStream(core_resp),
            extensions=core_resp.extensions,
        )

    async def aclose(self) -> None:
        await self._pool.aclose()


async def _read_bounded_bytes(response: httpx.Response, *, max_bytes: int) -> bytes:
    content_length_raw = response.headers.get("content-length")
    if content_length_raw is not None:
        try:
            declared = int(content_length_raw.strip())
        except ValueError:
            declared = -1
        if declared > max_bytes:
            raise _OidcResponseTooLargeError(max_bytes)
    buf = bytearray()
    chunk_size = min(65_536, max_bytes)
    async for chunk in response.aiter_bytes(chunk_size=chunk_size):
        if len(buf) + len(chunk) > max_bytes:
            raise _OidcResponseTooLargeError(max_bytes)
        buf.extend(chunk)
    return bytes(buf)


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
            or self.leeway_seconds > _MAX_LEEWAY_SECONDS
        ):
            raise ValueError(f"leeway_seconds must be finite and in [0, {_MAX_LEEWAY_SECONDS}]")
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
class _ParsedJwk:
    key: AllowedPublicKeys
    kty: str
    alg: str | None = None

    def allowed_algorithms(self) -> tuple[str, ...]:
        if self.alg is not None:
            return (self.alg,)
        if self.kty == "RSA":
            return _RSA_ALGORITHMS
        if self.kty == "EC":
            return _EC_ALGORITHMS
        return ()


@dataclass(frozen=True)
class _CachedJwksEntry:
    keys_by_kid: dict[str, _ParsedJwk]
    kidless_keys: tuple[_ParsedJwk, ...]
    fetched_at: float


def _parse_str_tuple(raw: object) -> tuple[str, ...]:
    if isinstance(raw, str):
        return tuple(part for part in raw.split() if part)
    if isinstance(raw, list):
        return tuple(str(item).strip() for item in raw if isinstance(item, str) and item.strip())
    return ()


def _parse_audiences(raw: object) -> tuple[str, ...]:
    if isinstance(raw, str) and raw.strip():
        return (raw.strip(),)
    if isinstance(raw, list):
        return tuple(item.strip() for item in raw if isinstance(item, str) and item.strip())
    return ()


def _parse_mfa_verified(payload: dict[str, object]) -> bool:
    amr = payload.get("amr")
    if isinstance(amr, list):
        for item in amr:
            if isinstance(item, str) and item.strip().lower() in _MFA_AMR_VALUES:
                return True
    acr = payload.get("acr")
    return isinstance(acr, str) and "mfa" in acr.lower()


def _parse_actor_type(payload: dict[str, object]) -> ActorType:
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


def _extract_public_keys_from_jwks(
    raw_body: object, *, max_keys: int
) -> tuple[dict[str, _ParsedJwk], tuple[_ParsedJwk, ...]]:
    if not isinstance(raw_body, dict):
        return {}, ()
    raw_keys = raw_body.get("keys")
    if not isinstance(raw_keys, list):
        return {}, ()
    keys_by_kid: dict[str, _ParsedJwk] = {}
    kidless: list[_ParsedJwk] = []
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
            if not isinstance(jwk_alg_raw, str) or jwk_alg_raw not in _ALLOWED_ALGORITHMS_SET:
                continue
            if kty_raw == "RSA" and jwk_alg_raw not in _RSA_ALGORITHMS:
                continue
            if kty_raw == "EC" and jwk_alg_raw not in _EC_ALGORITHMS:
                continue
            jwk_alg = jwk_alg_raw
        try:
            jwk_obj = jwt.PyJWK.from_dict(entry)
        except (jwt.PyJWKError, ValueError, TypeError):
            continue
        parsed = _ParsedJwk(key=jwk_obj.key, kty=kty_raw, alg=jwk_alg)
        kid_raw = entry.get("kid")
        if isinstance(kid_raw, str) and kid_raw.strip():
            keys_by_kid[kid_raw] = parsed
        else:
            kidless.append(parsed)
    return keys_by_kid, tuple(kidless)


def _headers_for_url(issuer: TrustedIssuerDTO, target_url: str) -> dict[str, str]:
    if not issuer.host_header_override:
        return {}
    # Never leak Host header override onto cross-host CDN/IdP JWKS endpoints.
    if urlparse(target_url).netloc == urlparse(issuer.issuer_url).netloc:
        return {"Host": issuer.host_header_override}
    return {}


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
        self._resolver = resolver
        self._clock = clock
        self._wall_clock = wall_clock
        if http_client is not None:
            self._http_client = http_client
            self._owns_client = False
        else:
            transport = _OidcSsrfPinnedTransport(
                ssrf_policy=self._options.ssrf_policy,
                resolver=self._resolver,
            )
            self._http_client = httpx.AsyncClient(
                timeout=httpx.Timeout(self._options.http_timeout_seconds),
                transport=transport,
                follow_redirects=False,
            )
            self._owns_client = True
        self._jwks_cache: OrderedDict[str, _CachedJwksEntry] = OrderedDict()
        self._issuer_locks: OrderedDict[str, asyncio.Lock] = OrderedDict()
        self._last_forced_refresh: dict[str, float] = {}
        self._last_fetch_failure: dict[str, float] = {}

    async def aclose(self) -> None:
        if self._owns_client:
            await self._http_client.aclose()

    def invalidate_issuer(self, issuer_url: str) -> None:
        """Evict cached JWKS and refresh timestamps for an issuer."""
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

    async def _fetch_json_bounded(
        self,
        *,
        url: str,
        issuer: TrustedIssuerDTO,
        max_bytes: int,
        label: str,
    ) -> Result[object, DomainError]:
        ssrf_res = await validate_target_url_async(
            url, policy=self._options.ssrf_policy, resolver=self._resolver
        )
        if ssrf_res.is_err:
            logger.error(
                "oidc_egress_ssrf_blocked",
                label=label,
                url=sanitize_url_for_logging(url),
                error=ssrf_res.unwrap_err().message,
            )
            return Result.fail(
                DomainError(
                    code="OIDC_JWKS_UNAVAILABLE",
                    message=f"OIDC {label} endpoint blocked by egress SSRF policy.",
                    remediation_hint="Verify INTEGRENA_OIDC_ISSUER_URL and INTEGRENA_OIDC_JWKS_URI.",
                    retryable=False,
                )
            )
        headers = _headers_for_url(issuer, url)
        try:
            async with self._http_client.stream(
                "GET", url, headers=headers, follow_redirects=False
            ) as resp:
                resp.raise_for_status()
                raw_bytes = await _read_bounded_bytes(resp, max_bytes=max_bytes)
            return Result.ok(json.loads(raw_bytes.decode("utf-8")))
        except _OidcSsrfError as exc:
            logger.error(
                "oidc_egress_ssrf_blocked",
                label=label,
                url=sanitize_url_for_logging(url),
                error=exc.domain_error.message,
            )
            return Result.fail(
                DomainError(
                    code="OIDC_JWKS_UNAVAILABLE",
                    message=f"OIDC {label} TCP connect blocked by SSRF policy.",
                    remediation_hint="Verify OIDC issuer/JWKS DNS resolution and SSRF policy.",
                    retryable=False,
                )
            )
        except _OidcResponseTooLargeError:
            logger.error(
                "oidc_response_too_large",
                label=label,
                url=sanitize_url_for_logging(url),
                max_bytes=max_bytes,
            )
            return Result.fail(
                DomainError(
                    code="OIDC_JWKS_UNAVAILABLE",
                    message=f"OIDC {label} response exceeded {max_bytes} byte safety ceiling.",
                    remediation_hint="Verify OIDC endpoint configuration.",
                    retryable=False,
                )
            )
        except (
            httpx.HTTPError,
            httpcore.NetworkError,
            httpcore.TimeoutException,
            httpcore.ProtocolError,
            httpcore.ProxyError,
            httpcore.UnsupportedProtocol,
            ssl.SSLError,
            OSError,
            UnicodeDecodeError,
            ValueError,
        ) as exc:
            logger.error(
                "oidc_http_fetch_failed",
                label=label,
                url=sanitize_url_for_logging(url),
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                DomainError(
                    code="OIDC_JWKS_UNAVAILABLE",
                    message=f"OIDC {label} could not be fetched.",
                    remediation_hint="Verify IdP connectivity and INTEGRENA_OIDC_JWKS_URI.",
                    retryable=True,
                )
            )

    async def _fetch_jwks_locked(
        self, issuer: TrustedIssuerDTO
    ) -> Result[_CachedJwksEntry, DomainError]:
        jwks_url = issuer.jwks_uri
        if not jwks_url:
            discovery_url = f"{issuer.issuer_url.rstrip('/')}/.well-known/openid-configuration"
            disc_res = await self._fetch_json_bounded(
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
                    DomainError(
                        code="OIDC_JWKS_UNAVAILABLE",
                        message="OIDC discovery document missing string 'jwks_uri'.",
                        remediation_hint="Configure INTEGRENA_OIDC_JWKS_URI explicitly.",
                        retryable=False,
                    )
                )
            # OIDC Discovery 1.0 §4.3: discovery `issuer` is REQUIRED and MUST match issuer_url exactly.
            disc_issuer = disc_body.get("issuer")
            if not isinstance(disc_issuer, str) or disc_issuer.strip() != issuer.issuer_url.strip():
                return Result.fail(
                    DomainError(
                        code="OIDC_JWKS_UNAVAILABLE",
                        message="OIDC discovery 'issuer' is missing or does not match configured issuer_url.",
                        remediation_hint="Verify INTEGRENA_OIDC_ISSUER_URL matches IdP metadata exactly.",
                        retryable=False,
                    )
                )
            jwks_url = str(disc_body["jwks_uri"]).strip()

        jwks_res = await self._fetch_json_bounded(
            url=jwks_url,
            issuer=issuer,
            max_bytes=self._options.max_jwks_response_bytes,
            label="jwks",
        )
        if jwks_res.is_err:
            return Result.fail(jwks_res.unwrap_err())

        keys_by_kid, kidless_keys = _extract_public_keys_from_jwks(
            jwks_res.unwrap(), max_keys=self._options.max_jwks_keys
        )
        if not keys_by_kid and not kidless_keys:
            return Result.fail(
                DomainError(
                    code="OIDC_JWKS_EMPTY",
                    message="OIDC JWKS endpoint returned zero usable RSA/EC signing keys.",
                    remediation_hint="Verify IdP JWKS response contains valid RSA/EC signing keys.",
                    retryable=True,
                )
            )
        issuer_key = issuer.issuer_url.strip()
        cached = _CachedJwksEntry(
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
            return DomainError(
                code="OIDC_JWKS_UNAVAILABLE",
                message="OIDC JWKS refresh is backing off after recent fetch failure.",
                remediation_hint="Retry shortly after IdP connectivity recovers.",
                retryable=True,
            )
        return None

    async def _fetch_and_select_locked(
        self,
        *,
        issuer: TrustedIssuerDTO,
        issuer_key: str,
        kid: str | None,
        record_cooldown: bool,
    ) -> Result[_ParsedJwk, DomainError]:
        fetched = await self._fetch_jwks_locked(issuer)
        if fetched.is_err:
            self._last_fetch_failure[issuer_key] = self._clock()
            return Result.fail(fetched.unwrap_err())
        if record_cooldown:
            self._last_forced_refresh[issuer_key] = self._clock()
        self._last_fetch_failure.pop(issuer_key, None)
        selected = self._select_key(fetched.unwrap(), kid)
        if selected is None:
            return Result.fail(
                DomainError(
                    code="OIDC_UNKNOWN_KID",
                    message=f"No JWKS signing key matched kid '{kid or ''}'.",
                    remediation_hint="Verify IdP key rotation and token signing key ID.",
                    retryable=False,
                )
            )
        return Result.ok(selected)

    async def _resolve_signing_key(
        self,
        issuer: TrustedIssuerDTO,
        kid: str | None,
    ) -> Result[_ParsedJwk, DomainError]:
        issuer_key = issuer.issuer_url.strip()
        now = self._clock()
        entry = self._jwks_cache.get(issuer_key)
        is_fresh = entry is not None and (now - entry.fetched_at) < self._options.jwks_ttl_seconds

        if is_fresh and entry is not None:
            key = self._select_key(entry, kid)
            if key is not None:
                return Result.ok(key)

        async with self._lock_for(issuer_key):
            now = self._clock()
            entry = self._jwks_cache.get(issuer_key)
            is_fresh = (
                entry is not None and (now - entry.fetched_at) < self._options.jwks_ttl_seconds
            )
            if is_fresh and entry is not None:
                existing = self._select_key(entry, kid)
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
                        DomainError(
                            code="OIDC_UNKNOWN_KID",
                            message="Token signing key not found during JWKS refresh cooldown.",
                            remediation_hint="Retry after JWKS refresh cooldown or re-authenticate.",
                            retryable=False,
                        )
                    )
            return await self._fetch_and_select_locked(
                issuer=issuer,
                issuer_key=issuer_key,
                kid=kid,
                record_cooldown=is_fresh,
            )

    async def _refresh_signing_key_after_mismatch(
        self,
        issuer: TrustedIssuerDTO,
        kid: str | None,
    ) -> Result[_ParsedJwk, DomainError]:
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
                    existing = self._select_key(entry, kid)
                    if existing is not None:
                        return Result.ok(existing)
                return Result.fail(
                    DomainError(
                        code="OIDC_INVALID_SIGNATURE",
                        message="Token signing key not found during JWKS refresh cooldown.",
                        remediation_hint="Retry after JWKS refresh cooldown or re-authenticate.",
                        retryable=False,
                    )
                )
            return await self._fetch_and_select_locked(
                issuer=issuer,
                issuer_key=issuer_key,
                kid=kid,
                record_cooldown=True,
            )

    @staticmethod
    def _select_key(entry: _CachedJwksEntry, kid: str | None) -> _ParsedJwk | None:
        if kid:
            return entry.keys_by_kid.get(kid)
        total = len(entry.keys_by_kid) + len(entry.kidless_keys)
        if total == 1:
            if entry.kidless_keys:
                return entry.kidless_keys[0]
            return next(iter(entry.keys_by_kid.values()))
        return None

    async def verify(self, token: str) -> Result[TokenClaims, DomainError]:
        """Verify an RFC 7519 Bearer JWT against cataloged trusted issuers with rotation retry."""
        clean_token = token.strip()
        if not clean_token:
            return Result.fail(
                DomainError(
                    code="DENIED_UNAUTHENTICATED",
                    message="Bearer token is empty.",
                    remediation_hint="Provide a valid OIDC Bearer access token.",
                    retryable=False,
                )
            )
        if len(clean_token.encode("utf-8")) > self._options.max_token_bytes:
            return Result.fail(
                DomainError(
                    code="DENIED_UNAUTHENTICATED",
                    message="Bearer token exceeds maximum permitted size.",
                    remediation_hint="Provide a standard compact OIDC Bearer JWT.",
                    retryable=False,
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
                DomainError(
                    code="DENIED_UNAUTHENTICATED",
                    message="Malformed JWT token.",
                    remediation_hint="Acquire a fresh RFC 7519 JWT from the configured OIDC IdP.",
                    retryable=False,
                )
            )

        alg = unverified_header.get("alg")
        if not isinstance(alg, str) or alg not in _ALLOWED_ALGORITHMS_SET:
            return Result.fail(
                DomainError(
                    code="DENIED_UNAUTHENTICATED",
                    message=f"Unsupported JWT signing algorithm '{alg}'.",
                    remediation_hint=f"Use one of {', '.join(_ALLOWED_ALGORITHMS)}.",
                    retryable=False,
                )
            )

        if not isinstance(unverified_payload, dict) or not isinstance(
            unverified_payload.get("iss"), str
        ):
            return Result.fail(
                DomainError(
                    code="DENIED_UNTRUSTED_ISSUER",
                    message="JWT missing string 'iss' claim.",
                    remediation_hint="Configure IdP to emit standard OIDC 'iss' claim.",
                    retryable=False,
                )
            )

        raw_issuer = str(unverified_payload["iss"]).strip()
        trusted = self._catalog.get_trusted_issuer(raw_issuer)
        if trusted is None or not trusted.is_active:
            return Result.fail(
                DomainError(
                    code="DENIED_UNTRUSTED_ISSUER",
                    message=f"OIDC issuer '{sanitize_url_for_logging(raw_issuer)}' is not trusted.",
                    remediation_hint="Register the IdP issuer in INTEGRENA_OIDC_ISSUER_URL.",
                    retryable=False,
                )
            )
        if not trusted.allowed_audiences:
            return Result.fail(
                DomainError(
                    code="DENIED_UNAUTHENTICATED",
                    message="Trusted issuer has no configured allowed_audiences (fail-closed).",
                    remediation_hint="Configure INTEGRENA_OIDC_AUDIENCE.",
                    retryable=False,
                )
            )

        kid_raw = unverified_header.get("kid")
        kid = str(kid_raw) if isinstance(kid_raw, str) and kid_raw else None
        key_res = await self._resolve_signing_key(trusted, kid)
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
        payload = decoded_res.unwrap()

        # Strict RFC 7519 / RFC 8725 audience validation (never conflate azp with aud).
        audiences = _parse_audiences(payload.get("aud"))
        azp_raw = payload.get("azp")
        azp = str(azp_raw).strip() if isinstance(azp_raw, str) and azp_raw.strip() else None
        allowed_aud_set = set(trusted.allowed_audiences)
        if not any(a in allowed_aud_set for a in audiences):
            return Result.fail(
                DomainError(
                    code="DENIED_UNAUTHENTICATED",
                    message="JWT 'aud' claim does not match allowed utility audiences.",
                    remediation_hint="Request a token targeting the configured Integrena API audience.",
                    retryable=False,
                )
            )
        if trusted.allowed_azp:
            allowed_azp_set = set(trusted.allowed_azp)
            if azp is None or azp not in allowed_azp_set:
                return Result.fail(
                    DomainError(
                        code="DENIED_UNAUTHENTICATED",
                        message="JWT 'azp' authorized party is missing or not allowed.",
                        remediation_hint="Use an authorized OIDC client application.",
                        retryable=False,
                    )
                )

        sub_raw = payload.get("sub")
        if not isinstance(sub_raw, str) or not sub_raw.strip():
            return Result.fail(
                DomainError(
                    code="DENIED_UNAUTHENTICATED",
                    message="JWT missing non-empty 'sub' claim.",
                    remediation_hint="Configure IdP to include subject ('sub') claim.",
                    retryable=False,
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
                DomainError(
                    code="DENIED_UNAUTHENTICATED",
                    message="JWT missing finite numeric 'exp' claim.",
                    remediation_hint="Configure IdP to include standard JWT expiration.",
                    retryable=False,
                )
            )
        if (
            not isinstance(iat_raw, (int, float))
            or isinstance(iat_raw, bool)
            or not math.isfinite(float(iat_raw))
        ):
            return Result.fail(
                DomainError(
                    code="DENIED_UNAUTHENTICATED",
                    message="JWT missing finite numeric 'iat' claim (required for revocation).",
                    remediation_hint="Configure IdP to emit standard RFC 7519 'iat' claim.",
                    retryable=False,
                )
            )
        issued_ts = float(iat_raw)
        if issued_ts > (self._wall_clock() + self._options.leeway_seconds):
            return Result.fail(
                DomainError(
                    code="DENIED_UNAUTHENTICATED",
                    message="JWT 'iat' claim is in the future beyond permitted leeway.",
                    remediation_hint="Check clock synchronization between IdP and utility cell.",
                    retryable=False,
                )
            )

        verified_issuer = str(payload["iss"]).strip()
        scopes = _parse_str_tuple(payload.get("scope")) or _parse_str_tuple(payload.get("scp"))
        roles = _parse_str_tuple(payload.get("roles"))
        email_raw = payload.get("email")
        email = str(email_raw).strip() if isinstance(email_raw, str) and email_raw.strip() else None
        email_verified = bool(
            payload.get("email_verified") is True or payload.get("emailVerified") is True
        )
        jti_raw = payload.get("jti")
        jti = str(jti_raw).strip() if isinstance(jti_raw, str) and jti_raw.strip() else None
        name_raw = payload.get("name")
        display_name = (
            str(name_raw).strip() if isinstance(name_raw, str) and name_raw.strip() else None
        )
        bound_org_raw = payload.get("org_unit_id")
        bound_org = (
            str(bound_org_raw).strip()
            if isinstance(bound_org_raw, str) and bound_org_raw.strip()
            else None
        )

        try:
            expires_at = datetime.fromtimestamp(float(exp_raw), tz=UTC)
            issued_at = datetime.fromtimestamp(issued_ts, tz=UTC)
        except (OverflowError, OSError, ValueError):
            return Result.fail(
                DomainError(
                    code="DENIED_UNAUTHENTICATED",
                    message="JWT 'exp' or 'iat' timestamp is out of valid UTC datetime range.",
                    remediation_hint="Configure IdP to emit standard Unix epoch seconds for 'exp' and 'iat'.",
                    retryable=False,
                )
            )

        return Result.ok(
            TokenClaims(
                subject=sub_raw.strip(),
                issuer=verified_issuer,
                audiences=audiences,
                expires_at=expires_at,
                issued_at=issued_at,
                jti=jti,
                email=email,
                email_verified=email_verified,
                display_name=display_name,
                actor_type=_parse_actor_type(payload),
                mfa_verified=_parse_mfa_verified(payload),
                token_scopes=scopes,
                roles=roles,
                bound_org_unit_id=bound_org,
                azp=azp,
            )
        )

    def _decode_once(
        self,
        *,
        clean_token: str,
        trusted: TrustedIssuerDTO,
        parsed_jwk: _ParsedJwk,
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
        parsed_jwk: _ParsedJwk,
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
                DomainError(
                    code="DENIED_UNAUTHENTICATED",
                    message="JWT token has expired.",
                    remediation_hint="Refresh the access token with the OIDC IdP.",
                    retryable=False,
                )
            )
        except (jwt.InvalidSignatureError, jwt.InvalidKeyError, jwt.InvalidAlgorithmError):
            refreshed = await self._refresh_signing_key_after_mismatch(trusted, kid)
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
                    DomainError(
                        code="DENIED_UNAUTHENTICATED",
                        message="JWT signature verification failed after JWKS key refresh.",
                        remediation_hint="Re-authenticate with the OIDC IdP.",
                        retryable=False,
                    )
                )
        except jwt.PyJWTError as exc:
            return Result.fail(
                DomainError(
                    code="DENIED_UNAUTHENTICATED",
                    message=f"JWT validation failed: {exc}",
                    remediation_hint="Provide a valid, unexpired OIDC Bearer token.",
                    retryable=False,
                )
            )
        return Result.fail(
            DomainError(
                code="DENIED_UNAUTHENTICATED",
                message="JWT payload was not a JSON object.",
                remediation_hint="Provide a standard RFC 7519 JWT.",
                retryable=False,
            )
        )
