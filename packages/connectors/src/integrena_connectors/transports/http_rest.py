"""Hardened async HTTP REST client with IP-pinned SSRF guard, single-flight OAuth2, 429 Retry-After, mTLS & Circuit Breaker."""

from __future__ import annotations

import asyncio
import contextlib
import email.utils
import json
import math
import random
import ssl
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum

import httpcore
import httpx
import structlog

from integrena_canonical import DomainError, JsonDict, Result
from integrena_connectors.ports.outbound import HttpClientPort, HttpResponseSnapshot
from integrena_connectors.transports.response_parsing import validate_endpoint_url_format
from integrena_security import (
    AsyncHostResolverPort,
    HostResolverPort,
    SsrfPolicy,
    sanitize_url_for_logging,
    scrub_string_value,
    validate_target_url_async,
)

logger = structlog.get_logger(__name__)

DEFAULT_MAX_RESPONSE_BYTES = 16 * 1024 * 1024  # 16 MiB
DEFAULT_MAX_OAUTH2_RESPONSE_BYTES = 64 * 1024  # 64 KiB
_CONSERVATIVE_OAUTH2_EXPIRES_FALLBACK_SECONDS = 60.0
IDEMPOTENT_HTTP_METHODS: frozenset[str] = frozenset({"GET", "HEAD", "OPTIONS", "PUT", "DELETE"})
DEFAULT_TRANSIENT_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})
PRE_SEND_NETWORK_EXCEPTIONS = (
    httpx.ConnectTimeout,
    httpx.ConnectError,
    httpx.PoolTimeout,
)
TRANSIENT_NETWORK_EXCEPTIONS = (
    httpx.ConnectTimeout,
    httpx.ConnectError,
    httpx.ReadTimeout,
    httpx.WriteTimeout,
    httpx.PoolTimeout,
    httpx.NetworkError,
    OSError,
)

_HTTPCORE_TO_HTTPX_EXC_MAP: tuple[tuple[type[BaseException], type[httpx.HTTPError]], ...] = (
    (httpcore.ConnectTimeout, httpx.ConnectTimeout),
    (httpcore.ReadTimeout, httpx.ReadTimeout),
    (httpcore.WriteTimeout, httpx.WriteTimeout),
    (httpcore.PoolTimeout, httpx.PoolTimeout),
    (httpcore.TimeoutException, httpx.TimeoutException),
    (httpcore.ConnectError, httpx.ConnectError),
    (httpcore.ReadError, httpx.ReadError),
    (httpcore.WriteError, httpx.WriteError),
    (httpcore.NetworkError, httpx.NetworkError),
    (httpcore.ProxyError, httpx.ProxyError),
    (httpcore.UnsupportedProtocol, httpx.UnsupportedProtocol),
    (httpcore.LocalProtocolError, httpx.LocalProtocolError),
    (httpcore.RemoteProtocolError, httpx.RemoteProtocolError),
    (httpcore.ProtocolError, httpx.ProtocolError),
)


class _SsrfPinnedConnectionError(Exception):
    """Raised inside the IP-pinned network backend when SSRF policy blocks a resolved IP."""

    def __init__(self, domain_error: DomainError) -> None:
        super().__init__(domain_error.message)
        self.domain_error = domain_error


class _ResponseTooLargeError(Exception):
    """Raised when a streamed HTTP response exceeds configured max_response_bytes."""

    def __init__(self, max_bytes: int) -> None:
        super().__init__(f"HTTP response exceeded ceiling of {max_bytes} bytes")
        self.max_bytes = max_bytes


def _find_ssl_error(exc: BaseException) -> ssl.SSLError | None:
    """Walk an exception cause/context chain to unwrap any underlying ``ssl.SSLError``."""
    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        if isinstance(cur, ssl.SSLError):
            return cur
        cur = cur.__cause__ if cur.__cause__ is not None else cur.__context__
    return None


@contextlib.contextmanager
def _map_httpcore_exceptions() -> Iterator[None]:
    """Translate ``httpcore`` exceptions into ``httpx`` / ``ssl.SSLError`` equivalents."""
    try:
        yield
    except _SsrfPinnedConnectionError:
        raise
    except Exception as exc:
        ssl_err = _find_ssl_error(exc)
        if ssl_err is not None:
            raise ssl_err from exc
        for core_cls, httpx_cls in _HTTPCORE_TO_HTTPX_EXC_MAP:
            if isinstance(exc, core_cls):
                raise httpx_cls(str(exc)) from exc
        raise


_SocketOption = (
    tuple[int, int, int] | tuple[int, int, bytes | bytearray] | tuple[int, int, None, int]
)


class SsrfPinnedAsyncNetworkBackend(httpcore.AsyncNetworkBackend):
    """DNS-rebinding-proof httpcore network backend that pins TCP connects to SSRF-validated IPs.

    Resolves DNS asynchronously via ``validate_target_url_async`` before every TCP connection,
    verifies all resolved IPs against ``SsrfPolicy``, and iterates across all validated IPs
    (supporting dual-stack AAAA+A fallback in IPv4-only pods) while httpcore preserves the
    original hostname for TLS SNI and the HTTP ``Host`` header.
    """

    def __init__(
        self,
        *,
        ssrf_policy: SsrfPolicy,
        resolver: AsyncHostResolverPort | HostResolverPort | None = None,
        inner: httpcore.AsyncNetworkBackend | None = None,
    ) -> None:
        self._ssrf_policy = ssrf_policy
        self._resolver = resolver
        self._inner = inner or httpcore.AnyIOBackend()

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
            raise _SsrfPinnedConnectionError(res.unwrap_err())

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
        raise httpcore.ConnectError(f"Unable to connect to any validated IP for '{host}'")

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,  # noqa: ASYNC109  # Required by httpcore.AsyncNetworkBackend LSP signature
        socket_options: Iterable[_SocketOption] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        _ = (path, timeout, socket_options)
        raise _SsrfPinnedConnectionError(
            DomainError(
                code="SSRF_BLOCKED",
                message="Unix domain socket connections are forbidden by outbound SSRF policy.",
                remediation_hint="Use HTTPS TCP endpoints exclusively.",
            )
        )

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


class _CoreResponseByteStream(httpx.AsyncByteStream):
    """Bridges an ``httpcore.Response`` async stream to ``httpx.AsyncByteStream`` with exception mapping."""

    def __init__(self, core_response: httpcore.Response) -> None:
        self._core_response = core_response

    async def __aiter__(self) -> AsyncIterator[bytes]:
        with _map_httpcore_exceptions():
            async for chunk in self._core_response.aiter_stream():
                yield chunk

    async def aclose(self) -> None:
        with _map_httpcore_exceptions():
            await self._core_response.aclose()


class _SsrfPinnedAsyncTransport(httpx.AsyncBaseTransport):
    """Production ``httpx.AsyncBaseTransport`` backed by an IP-pinned ``httpcore.AsyncConnectionPool``."""

    def __init__(
        self,
        *,
        ssl_context: ssl.SSLContext,
        ssrf_policy: SsrfPolicy,
        resolver: AsyncHostResolverPort | HostResolverPort | None = None,
    ) -> None:
        self._ssrf_policy = ssrf_policy
        backend = SsrfPinnedAsyncNetworkBackend(ssrf_policy=ssrf_policy, resolver=resolver)
        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=ssl_context,
            network_backend=backend,
            max_connections=100,
            max_keepalive_connections=20,
            keepalive_expiry=5.0,
        )

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if not self._ssrf_policy.allow_http and request.url.scheme.lower() != "https":
            raise _SsrfPinnedConnectionError(
                DomainError(
                    code="SSRF_BLOCKED",
                    message=f"URL scheme '{request.url.scheme}' is not permitted (allowed: https).",
                    remediation_hint="Use HTTPS for outbound utility endpoints.",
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
        with _map_httpcore_exceptions():
            core_resp = await self._pool.handle_async_request(core_req)
        return httpx.Response(
            status_code=core_resp.status,
            headers=core_resp.headers,
            stream=_CoreResponseByteStream(core_resp),
            extensions=core_resp.extensions,
        )

    async def aclose(self) -> None:
        await self._pool.aclose()


class CircuitState(StrEnum):
    """Per-endpoint circuit breaker states."""

    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


@dataclass(frozen=True)
class CircuitPermit:
    """Permit returned by ``EndpointCircuitBreaker.acquire_permit()`` tracking probe ownership."""

    allowed: bool
    is_half_open_probe: bool = False


@dataclass(frozen=True)
class CircuitBreakerConfig:
    """Configuration for per-endpoint outbound circuit breaker."""

    failure_threshold: int = 5
    recovery_timeout_seconds: float = 30.0
    half_open_max_probes: int = 1

    def __post_init__(self) -> None:
        if self.failure_threshold <= 0:
            raise ValueError("failure_threshold must be positive")
        if not math.isfinite(self.recovery_timeout_seconds) or self.recovery_timeout_seconds <= 0.0:
            raise ValueError("recovery_timeout_seconds must be finite and > 0")
        if self.half_open_max_probes <= 0:
            raise ValueError("half_open_max_probes must be positive")


class EndpointCircuitBreaker:
    """Async-safe per-endpoint circuit breaker preventing cascading stalls during HES/ERP outages."""

    def __init__(
        self,
        config: CircuitBreakerConfig | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._config = config or CircuitBreakerConfig()
        self._clock = clock
        self._lock = asyncio.Lock()
        self._state = CircuitState.CLOSED
        self._consecutive_failures = 0
        self._opened_at: float | None = None
        self._half_open_in_flight = 0

    @property
    def state(self) -> CircuitState:
        return self._state

    async def acquire_permit(self) -> CircuitPermit:
        async with self._lock:
            if self._state is CircuitState.CLOSED:
                return CircuitPermit(allowed=True, is_half_open_probe=False)
            if self._state is CircuitState.OPEN:
                elapsed = self._clock() - (self._opened_at if self._opened_at is not None else 0.0)
                if elapsed >= self._config.recovery_timeout_seconds:
                    self._state = CircuitState.HALF_OPEN
                    self._half_open_in_flight = 1
                    return CircuitPermit(allowed=True, is_half_open_probe=True)
                return CircuitPermit(allowed=False)
            if self._half_open_in_flight < self._config.half_open_max_probes:
                self._half_open_in_flight += 1
                return CircuitPermit(allowed=True, is_half_open_probe=True)
            return CircuitPermit(allowed=False)

    async def allow_request(self) -> bool:
        return (await self.acquire_permit()).allowed

    async def release_probe(self) -> None:
        """Release an in-flight HALF_OPEN probe permit upon task cancellation (prevents deadlock)."""
        async with self._lock:
            if self._state is CircuitState.HALF_OPEN and self._half_open_in_flight > 0:
                self._half_open_in_flight -= 1

    async def record_success(self) -> None:
        async with self._lock:
            self._consecutive_failures = 0
            self._opened_at = None
            self._half_open_in_flight = 0
            self._state = CircuitState.CLOSED

    async def record_failure(self) -> None:
        async with self._lock:
            if self._state is CircuitState.OPEN:
                # Never push out _opened_at due to late failures from requests started pre-OPEN.
                return
            if self._state is CircuitState.HALF_OPEN:
                self._state = CircuitState.OPEN
                self._opened_at = self._clock()
                self._half_open_in_flight = 0
                return
            self._consecutive_failures += 1
            if self._consecutive_failures >= self._config.failure_threshold:
                self._state = CircuitState.OPEN
                self._opened_at = self._clock()
                self._half_open_in_flight = 0


@dataclass(frozen=True)
class HttpRetryPolicy:
    """Immutable retry and bounded inline 429/503 Retry-After wait policy."""

    max_retries: int = 3
    base_backoff_seconds: float = 0.5
    max_wait_seconds: float = 60.0
    max_inline_wait_seconds: float = 5.0
    jitter_ratio: float = 0.2
    transient_status_codes: frozenset[int] = DEFAULT_TRANSIENT_STATUS_CODES

    def __post_init__(self) -> None:
        if self.max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        if not math.isfinite(self.base_backoff_seconds) or self.base_backoff_seconds < 0.0:
            raise ValueError("base_backoff_seconds must be finite and >= 0")
        if not math.isfinite(self.max_wait_seconds) or self.max_wait_seconds <= 0.0:
            raise ValueError("max_wait_seconds must be finite and > 0")
        if not math.isfinite(self.max_inline_wait_seconds) or self.max_inline_wait_seconds <= 0.0:
            raise ValueError("max_inline_wait_seconds must be finite and > 0")
        if (
            not math.isfinite(self.jitter_ratio)
            or self.jitter_ratio < 0.0
            or self.jitter_ratio > 1.0
        ):
            raise ValueError("jitter_ratio must be finite and in [0.0, 1.0]")


def parse_retry_after_seconds(
    header_value: str | None,
    *,
    now_utc: datetime | None = None,
    max_wait_seconds: float = 60.0,
) -> float | None:
    """Parse RFC-9110 ``Retry-After`` header (integer seconds or HTTP-date) clamped to ceiling."""
    if not header_value or not header_value.strip():
        return None
    raw = header_value.strip()
    try:
        seconds = float(raw)
        if math.isfinite(seconds) and seconds >= 0.0:
            return min(seconds, max_wait_seconds)
    except ValueError:
        pass
    try:
        parsed_dt = email.utils.parsedate_to_datetime(raw)
    except (TypeError, ValueError):
        return None
    if parsed_dt.tzinfo is None:
        parsed_dt = parsed_dt.replace(tzinfo=UTC)
    ref_now = now_utc or datetime.now(UTC)
    delta = (parsed_dt.astimezone(UTC) - ref_now.astimezone(UTC)).total_seconds()
    return min(max(delta, 0.0), max_wait_seconds)


@dataclass(frozen=True)
class OAuth2ClientCredentialsConfig:
    """Immutable validated OAuth2 Client Credentials configuration (secret excluded from repr)."""

    token_url: str
    client_id: str
    client_secret: str = field(repr=False)
    scope: str | None = None
    refresh_skew_seconds: float = 30.0

    def __post_init__(self) -> None:
        validate_endpoint_url_format(self.token_url, field_name="token_url")
        if not self.client_id.strip():
            raise ValueError("client_id must be non-empty")
        if not self.client_secret.strip():
            raise ValueError("client_secret must be non-empty")
        if not math.isfinite(self.refresh_skew_seconds) or self.refresh_skew_seconds < 0.0:
            raise ValueError("refresh_skew_seconds must be finite and >= 0.0")


@dataclass(frozen=True)
class MtlsConfig:
    """Mutual-TLS client certificate and CA bundle file paths (mounted via K8s ESO tmpfs)."""

    client_cert_path: str
    client_key_path: str
    ca_bundle_path: str | None = None
    key_password: str | None = field(default=None, repr=False)


def build_mtls_ssl_context(config: MtlsConfig) -> ssl.SSLContext:
    """Construct a hardened TLS 1.2+ SSLContext with client mTLS certificate chain."""
    ctx = ssl.create_default_context(
        purpose=ssl.Purpose.SERVER_AUTH,
        cafile=config.ca_bundle_path,
    )
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED
    ctx.load_cert_chain(
        certfile=config.client_cert_path,
        keyfile=config.client_key_path,
        password=config.key_password,
    )
    return ctx


def _build_default_tls_context() -> ssl.SSLContext:
    ctx = ssl.create_default_context(purpose=ssl.Purpose.SERVER_AUTH)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED
    return ctx


async def _read_bounded_response_bytes(
    response: httpx.Response,
    *,
    max_bytes: int,
) -> bytes:
    content_length_raw = response.headers.get("content-length")
    if content_length_raw is not None:
        try:
            declared = int(content_length_raw.strip())
        except ValueError:
            declared = -1
        if declared > max_bytes:
            raise _ResponseTooLargeError(max_bytes)

    buffer = bytearray()
    async for chunk in response.aiter_bytes():
        buffer.extend(chunk)
        if len(buffer) > max_bytes:
            raise _ResponseTooLargeError(max_bytes)
    return bytes(buffer)


def _parse_oauth2_expires_in(raw_value: object) -> float:
    if raw_value is None:
        return 3600.0
    if isinstance(raw_value, bool):
        return _CONSERVATIVE_OAUTH2_EXPIRES_FALLBACK_SECONDS
    if isinstance(raw_value, (int, float)):
        parsed = float(raw_value)
        return (
            parsed
            if math.isfinite(parsed) and parsed > 0.0
            else _CONSERVATIVE_OAUTH2_EXPIRES_FALLBACK_SECONDS
        )
    if isinstance(raw_value, str):
        try:
            parsed = float(raw_value.strip())
        except ValueError:
            return _CONSERVATIVE_OAUTH2_EXPIRES_FALLBACK_SECONDS
        return (
            parsed
            if math.isfinite(parsed) and parsed > 0.0
            else _CONSERVATIVE_OAUTH2_EXPIRES_FALLBACK_SECONDS
        )
    return _CONSERVATIVE_OAUTH2_EXPIRES_FALLBACK_SECONDS


class OAuth2SingleFlightTokenManager:
    """Single-flight OAuth2 Client Credentials token cache with SSRF validation & 401 anti-stampede."""

    def __init__(
        self,
        config: OAuth2ClientCredentialsConfig,
        *,
        http_client: httpx.AsyncClient,
        ssrf_policy: SsrfPolicy | None = None,
        resolver: AsyncHostResolverPort | HostResolverPort | None = None,
        max_response_bytes: int = DEFAULT_MAX_OAUTH2_RESPONSE_BYTES,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_response_bytes <= 0:
            raise ValueError("max_response_bytes must be positive")
        self._config = config
        self._http_client = http_client
        self._ssrf_policy = ssrf_policy or SsrfPolicy()
        self._resolver = resolver
        self._max_response_bytes = max_response_bytes
        self._clock = clock
        self._lock = asyncio.Lock()
        self._access_token: str | None = None
        self._expires_at: float = 0.0

    def _has_fresh_cached_token(self, now: float) -> bool:
        return self._access_token is not None and now < (
            self._expires_at - self._config.refresh_skew_seconds
        )

    async def get_bearer_token(self) -> Result[str, DomainError]:
        now = self._clock()
        if self._has_fresh_cached_token(now) and self._access_token is not None:
            return Result.ok(self._access_token)

        async with self._lock:
            now = self._clock()
            if self._has_fresh_cached_token(now) and self._access_token is not None:
                return Result.ok(self._access_token)
            return await self._fetch_token_locked()

    async def refresh_if_unchanged(self, failed_token: str) -> Result[str, DomainError]:
        """Refresh token only if another coroutine has not already rotated past ``failed_token``."""
        async with self._lock:
            now = self._clock()
            if (
                self._access_token is not None
                and self._access_token != failed_token
                and self._has_fresh_cached_token(now)
            ):
                return Result.ok(self._access_token)
            if self._access_token == failed_token:
                self._access_token = None
                self._expires_at = 0.0
            return await self._fetch_token_locked()

    async def _fetch_token_locked(self) -> Result[str, DomainError]:
        safe_url = sanitize_url_for_logging(self._config.token_url)
        ssrf_res = await validate_target_url_async(
            self._config.token_url,
            policy=self._ssrf_policy,
            resolver=self._resolver,
        )
        if ssrf_res.is_err:
            logger.error("oauth2_token_ssrf_blocked", token_url=safe_url)
            return Result.fail(ssrf_res.unwrap_err())

        form: dict[str, str] = {
            "grant_type": "client_credentials",
            "client_id": self._config.client_id,
            "client_secret": self._config.client_secret,
        }
        if self._config.scope:
            form["scope"] = self._config.scope

        try:
            async with self._http_client.stream(
                "POST", self._config.token_url, data=form, follow_redirects=False
            ) as resp:
                status_code = resp.status_code
                body_bytes = await _read_bounded_response_bytes(
                    resp, max_bytes=self._max_response_bytes
                )
        except _SsrfPinnedConnectionError as exc:
            return Result.fail(exc.domain_error)
        except _ResponseTooLargeError:
            logger.error(
                "oauth2_token_response_too_large",
                token_url=safe_url,
                max_bytes=self._max_response_bytes,
            )
            return Result.fail(
                DomainError(
                    code="HTTP_RESPONSE_TOO_LARGE",
                    message=(
                        f"OAuth2 token response exceeded ceiling of {self._max_response_bytes} bytes."
                    ),
                    remediation_hint="Verify OAuth2 token endpoint URL.",
                )
            )
        except (ssl.SSLError, httpx.HTTPError, OSError) as exc:
            safe_err = scrub_string_value(str(exc))
            logger.error("oauth2_token_network_error", token_url=safe_url, error=safe_err)
            return Result.fail(
                DomainError(
                    code="OAUTH2_TOKEN_FETCH_FAILED",
                    message=f"OAuth2 token request failed: {safe_err}",
                    remediation_hint="Verify identity provider connectivity and credentials.",
                )
            )

        if not (200 <= status_code < 300):
            logger.error("oauth2_token_rejected", token_url=safe_url, status_code=status_code)
            return Result.fail(
                DomainError(
                    code="OAUTH2_TOKEN_REJECTED",
                    message=f"OAuth2 token endpoint returned HTTP {status_code}.",
                    remediation_hint="Verify client_id, client_secret, scope, and direct token_url.",
                )
            )
        try:
            body: object = json.loads(body_bytes.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            return Result.fail(
                DomainError(
                    code="OAUTH2_INVALID_RESPONSE",
                    message=f"OAuth2 token response was not valid UTF-8 JSON: {exc}",
                    remediation_hint="Inspect OAuth2 token endpoint response.",
                )
            )
        if not isinstance(body, dict) or not isinstance(body.get("access_token"), str):
            return Result.fail(
                DomainError(
                    code="OAUTH2_INVALID_RESPONSE",
                    message="OAuth2 token response missing string 'access_token'.",
                    remediation_hint="Verify OAuth2 token endpoint contract.",
                )
            )
        token_val = str(body["access_token"]).strip()
        if not token_val:
            return Result.fail(
                DomainError(
                    code="OAUTH2_INVALID_RESPONSE",
                    message="OAuth2 token response returned an empty 'access_token'.",
                    remediation_hint="Verify identity provider token issuance configuration.",
                )
            )
        expires_in = _parse_oauth2_expires_in(body.get("expires_in"))
        self._access_token = token_val
        self._expires_at = self._clock() + expires_in
        return Result.ok(token_val)


class ResilientHttpClient(HttpClientPort):
    """Pooled async HTTP client with IP-pinned SSRF checks, bounded streaming, single-flight OAuth2 & Circuit Breaker."""

    def __init__(
        self,
        *,
        ssrf_policy: SsrfPolicy | None = None,
        resolver: AsyncHostResolverPort | HostResolverPort | None = None,
        retry_policy: HttpRetryPolicy | None = None,
        circuit_breaker: EndpointCircuitBreaker | None = None,
        oauth2_config: OAuth2ClientCredentialsConfig | None = None,
        mtls_config: MtlsConfig | None = None,
        timeout_seconds: float = 30.0,
        max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
        transport: httpx.AsyncBaseTransport | None = None,
        sleep_fn: Callable[[float], Awaitable[None]] | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_response_bytes <= 0:
            raise ValueError("max_response_bytes must be positive")
        if not math.isfinite(timeout_seconds) or timeout_seconds <= 0.0:
            raise ValueError("timeout_seconds must be finite and > 0")
        self._ssrf_policy = ssrf_policy or SsrfPolicy()
        self._resolver = resolver
        self._retry_policy = retry_policy or HttpRetryPolicy()
        self._circuit_breaker = circuit_breaker or EndpointCircuitBreaker(clock=clock)
        self._max_response_bytes = max_response_bytes
        self._clock = clock
        self._sleep = sleep_fn
        ssl_context = (
            build_mtls_ssl_context(mtls_config)
            if mtls_config is not None
            else _build_default_tls_context()
        )
        effective_transport: httpx.AsyncBaseTransport = (
            transport
            if transport is not None
            else _SsrfPinnedAsyncTransport(
                ssl_context=ssl_context,
                ssrf_policy=self._ssrf_policy,
                resolver=self._resolver,
            )
        )
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_seconds),
            transport=effective_transport,
            follow_redirects=False,
        )
        self._oauth2 = (
            OAuth2SingleFlightTokenManager(
                oauth2_config,
                http_client=self._client,
                ssrf_policy=self._ssrf_policy,
                resolver=self._resolver,
                clock=clock,
            )
            if oauth2_config is not None
            else None
        )

    @property
    def circuit_breaker(self) -> EndpointCircuitBreaker:
        return self._circuit_breaker

    async def aclose(self) -> None:
        await self._client.aclose()

    async def __aenter__(self) -> ResilientHttpClient:
        return self

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
        _ = (exc_type, exc, tb)
        await self.aclose()

    async def _wait(self, seconds: float) -> None:
        if seconds <= 0.0:
            return
        if self._sleep is not None:
            await self._sleep(seconds)
            return
        await asyncio.sleep(seconds)

    def _compute_backoff_seconds(self, attempt: int) -> float:
        base = float(self._retry_policy.base_backoff_seconds * (2.0**attempt))
        capped = float(min(base, self._retry_policy.max_wait_seconds))
        if self._retry_policy.jitter_ratio > 0.0 and capped > 0.0:
            jitter = capped * self._retry_policy.jitter_ratio * random.random()
            return float(min(capped + jitter, self._retry_policy.max_wait_seconds))
        return capped

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        json_body: JsonDict | None = None,
        content: bytes | None = None,
        content_factory: Callable[[], bytes] | None = None,
        params: Mapping[str, str] | None = None,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        body_variants = sum(1 for item in (json_body, content, content_factory) if item is not None)
        if body_variants > 1:
            return Result.fail(
                DomainError(
                    code="INVALID_HTTP_REQUEST",
                    message="Provide at most one of json_body, content, or content_factory.",
                    remediation_hint="Pass a single request body representation.",
                )
            )

        safe_url = sanitize_url_for_logging(url)
        ssrf_res = await validate_target_url_async(
            url, policy=self._ssrf_policy, resolver=self._resolver
        )
        if ssrf_res.is_err:
            return Result.fail(ssrf_res.unwrap_err())

        permit = await self._circuit_breaker.acquire_permit()
        if not permit.allowed:
            logger.error("http_circuit_breaker_open", method=method.upper(), url=safe_url)
            return Result.fail(
                DomainError(
                    code="CIRCUIT_BREAKER_OPEN",
                    message=f"Circuit breaker is OPEN for outbound endpoint '{safe_url}'.",
                    remediation_hint="Wait for recovery timeout or verify downstream utility endpoint health.",
                )
            )

        outcome_recorded = False
        try:
            req_headers = {
                k: v
                for k, v in (headers or {}).items()
                if not (self._oauth2 is not None and k.lower() == "authorization")
            }
            used_token: str | None = None
            refreshed_once = False
            if self._oauth2 is not None:
                tok_res = await self._oauth2.get_bearer_token()
                if tok_res.is_err:
                    await self._circuit_breaker.record_failure()
                    outcome_recorded = True
                    return Result.fail(tok_res.unwrap_err())
                used_token = tok_res.unwrap()
                req_headers["Authorization"] = f"Bearer {used_token}"

            upper_method = method.upper()
            is_idempotent = upper_method in IDEMPOTENT_HTTP_METHODS
            attempt = 0

            while True:
                attempt_content = content_factory() if content_factory is not None else content
                try:
                    async with self._client.stream(
                        upper_method,
                        url,
                        headers=req_headers,
                        json=json_body,
                        content=attempt_content,
                        params=params,
                    ) as response:
                        status_code = response.status_code
                        resp_headers = dict(response.headers)
                        resp_url = str(response.url)
                        body_bytes = await _read_bounded_response_bytes(
                            response, max_bytes=self._max_response_bytes
                        )
                except _SsrfPinnedConnectionError as exc:
                    await self._circuit_breaker.record_failure()
                    outcome_recorded = True
                    return Result.fail(exc.domain_error)
                except _ResponseTooLargeError:
                    await self._circuit_breaker.record_failure()
                    outcome_recorded = True
                    logger.error(
                        "http_response_too_large",
                        method=upper_method,
                        url=safe_url,
                        max_bytes=self._max_response_bytes,
                    )
                    return Result.fail(
                        DomainError(
                            code="HTTP_RESPONSE_TOO_LARGE",
                            message=(
                                f"Outbound {upper_method} response exceeded limit of "
                                f"{self._max_response_bytes} bytes."
                            ),
                            remediation_hint="Use Claim-Check or streaming downloads for large payloads.",
                        )
                    )
                except ssl.SSLError as exc:
                    await self._circuit_breaker.record_failure()
                    outcome_recorded = True
                    safe_err = scrub_string_value(str(exc))
                    logger.error(
                        "http_tls_error",
                        method=upper_method,
                        url=safe_url,
                        error=safe_err,
                    )
                    return Result.fail(
                        DomainError(
                            code="HTTP_TLS_ERROR",
                            message=f"TLS/mTLS handshake failed for {safe_url}: {safe_err}",
                            remediation_hint="Verify CA bundle, server certificate SAN, and mTLS client key.",
                        )
                    )
                except TRANSIENT_NETWORK_EXCEPTIONS as exc:
                    ssl_cause = _find_ssl_error(exc)
                    if ssl_cause is not None:
                        await self._circuit_breaker.record_failure()
                        outcome_recorded = True
                        safe_ssl_err = scrub_string_value(str(ssl_cause))
                        logger.error(
                            "http_tls_error",
                            method=upper_method,
                            url=safe_url,
                            error=safe_ssl_err,
                        )
                        return Result.fail(
                            DomainError(
                                code="HTTP_TLS_ERROR",
                                message=f"TLS/mTLS handshake failed for {safe_url}: {safe_ssl_err}",
                                remediation_hint="Verify CA bundle, server certificate SAN, and mTLS client key.",
                            )
                        )
                    safe_err = scrub_string_value(str(exc))
                    if not is_idempotent and not isinstance(exc, PRE_SEND_NETWORK_EXCEPTIONS):
                        await self._circuit_breaker.record_failure()
                        outcome_recorded = True
                        logger.error(
                            "http_non_idempotent_post_send_error",
                            method=upper_method,
                            url=safe_url,
                            error=safe_err,
                        )
                        return Result.fail(
                            DomainError(
                                code="HTTP_TRANSPORT_ERROR",
                                message=f"Outbound {upper_method} failed after send: {safe_err}",
                                remediation_hint="Check delivery_ledger before retrying to prevent duplicate side effects.",
                            )
                        )
                    if attempt >= self._retry_policy.max_retries:
                        await self._circuit_breaker.record_failure()
                        outcome_recorded = True
                        logger.error(
                            "http_network_retries_exhausted",
                            method=upper_method,
                            url=safe_url,
                            attempts=attempt + 1,
                            error=safe_err,
                        )
                        return Result.fail(
                            DomainError(
                                code="HTTP_TRANSPORT_ERROR",
                                message=f"Outbound {upper_method} failed after {attempt + 1} attempts: {safe_err}",
                                remediation_hint="Inspect network connectivity / VPN / PrivateLink health.",
                            )
                        )
                    wait_s = self._compute_backoff_seconds(attempt)
                    if wait_s > self._retry_policy.max_inline_wait_seconds:
                        await self._circuit_breaker.record_failure()
                        outcome_recorded = True
                        return Result.fail(
                            DomainError(
                                code="HTTP_TRANSPORT_ERROR",
                                message=(
                                    f"Outbound {upper_method} backoff ({wait_s:.1f}s) deferred "
                                    f"to workflow retry: {safe_err}"
                                ),
                                remediation_hint="Let Temporal activity retry handle extended backoff.",
                            )
                        )
                    logger.warning(
                        "http_network_retrying",
                        method=upper_method,
                        url=safe_url,
                        attempt=attempt + 1,
                        wait_seconds=round(wait_s, 3),
                    )
                    await self._wait(wait_s)
                    attempt += 1
                    continue
                except httpx.HTTPError as exc:
                    await self._circuit_breaker.record_failure()
                    outcome_recorded = True
                    safe_err = scrub_string_value(str(exc))
                    return Result.fail(
                        DomainError(
                            code="HTTP_TRANSPORT_ERROR",
                            message=f"Outbound HTTP error: {safe_err}",
                            remediation_hint="Inspect TLS certificates and request formatting.",
                        )
                    )

                if status_code == 401 and self._oauth2 is not None and not refreshed_once:
                    refreshed_once = True
                    tok_res = await self._oauth2.refresh_if_unchanged(used_token or "")
                    if tok_res.is_err:
                        await self._circuit_breaker.record_failure()
                        outcome_recorded = True
                        return Result.fail(tok_res.unwrap_err())
                    used_token = tok_res.unwrap()
                    req_headers["Authorization"] = f"Bearer {used_token}"
                    continue

                retry_after_header = next(
                    (v for k, v in resp_headers.items() if k.lower() == "retry-after"),
                    None,
                )
                retry_after_s = parse_retry_after_seconds(
                    retry_after_header,
                    max_wait_seconds=self._retry_policy.max_wait_seconds,
                )

                if status_code in self._retry_policy.transient_status_codes:
                    safe_non_idempotent = status_code == 429 or (
                        status_code == 503 and retry_after_s is not None
                    )
                    can_retry = (is_idempotent or safe_non_idempotent) and (
                        attempt < self._retry_policy.max_retries
                    )
                    if can_retry:
                        wait_s = (
                            retry_after_s
                            if retry_after_s is not None
                            else self._compute_backoff_seconds(attempt)
                        )
                        if wait_s <= self._retry_policy.max_inline_wait_seconds:
                            logger.warning(
                                "http_transient_status_retrying",
                                method=upper_method,
                                url=safe_url,
                                status_code=status_code,
                                attempt=attempt + 1,
                                wait_seconds=round(wait_s, 3),
                            )
                            await self._wait(wait_s)
                            attempt += 1
                            continue

                if status_code >= 500 or status_code == 429:
                    await self._circuit_breaker.record_failure()
                else:
                    await self._circuit_breaker.record_success()
                outcome_recorded = True

                return Result.ok(
                    HttpResponseSnapshot(
                        status_code=status_code,
                        headers=resp_headers,
                        body_bytes=body_bytes,
                        url=resp_url,
                        attempts=attempt + 1,
                        retry_after_seconds=retry_after_s,
                    )
                )
        except BaseException:
            if permit.is_half_open_probe and not outcome_recorded:
                await asyncio.shield(self._circuit_breaker.release_probe())
            raise
