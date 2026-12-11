"""Centralized IP-pinned SSRF-safe httpcore/httpx network backend and bounded response streaming."""

from __future__ import annotations

import contextlib
import ssl
from collections.abc import AsyncIterator, Iterable, Iterator

import httpcore
import httpx

from security.ssrf import (
    AsyncHostResolverPort,
    HostResolverPort,
    SsrfPolicy,
    validate_target_url_async,
)
from seedwork import DomainError, ValidationError

DEFAULT_MAX_RESPONSE_BYTES = 16 * 1024 * 1024  # 16 MiB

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

SocketOption = (
    tuple[int, int, int] | tuple[int, int, bytes | bytearray] | tuple[int, int, None, int]
)


class SsrfPinnedConnectionError(Exception):
    """Raised inside the IP-pinned network backend when SSRF policy blocks a target or IP."""

    def __init__(self, domain_error: DomainError) -> None:
        super().__init__(domain_error.message)
        self.domain_error = domain_error


class ResponseTooLargeError(Exception):
    """Raised when a streamed HTTP response exceeds configured max_response_bytes."""

    def __init__(self, max_bytes: int) -> None:
        super().__init__(f"HTTP response exceeded ceiling of {max_bytes} bytes")
        self.max_bytes = max_bytes


def find_ssl_error(exc: BaseException) -> ssl.SSLError | None:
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
def map_httpcore_exceptions() -> Iterator[None]:
    """Translate ``httpcore`` exceptions into ``httpx`` / ``ssl.SSLError`` equivalents."""
    try:
        yield
    except SsrfPinnedConnectionError:
        raise
    except Exception as exc:
        ssl_err = find_ssl_error(exc)
        if ssl_err is not None:
            if ssl_err is exc:
                raise
            raise ssl_err from None
        for core_cls, httpx_cls in _HTTPCORE_TO_HTTPX_EXC_MAP:
            if isinstance(exc, core_cls):
                raise httpx_cls(str(exc)) from exc
        raise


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
        socket_options: Iterable[SocketOption] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        bracketed = f"[{host}]" if ":" in host and not host.startswith("[") else host
        probe_scheme = "http" if self._ssrf_policy.allow_http else "https"
        probe_url = f"{probe_scheme}://{bracketed}:{port}"
        res = await validate_target_url_async(
            probe_url,
            policy=self._ssrf_policy,
            resolver=self._resolver,
        )
        if res.is_err:
            raise SsrfPinnedConnectionError(res.unwrap_err())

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
        socket_options: Iterable[SocketOption] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        _ = (path, timeout, socket_options)
        raise SsrfPinnedConnectionError(
            ValidationError(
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
        with map_httpcore_exceptions():
            async for chunk in self._core_response.aiter_stream():
                yield chunk

    async def aclose(self) -> None:
        with map_httpcore_exceptions():
            await self._core_response.aclose()


class SsrfPinnedAsyncTransport(httpx.AsyncBaseTransport):
    """Production ``httpx.AsyncBaseTransport`` backed by an IP-pinned ``httpcore.AsyncConnectionPool``."""

    def __init__(
        self,
        *,
        ssrf_policy: SsrfPolicy,
        ssl_context: ssl.SSLContext | None = None,
        resolver: AsyncHostResolverPort | HostResolverPort | None = None,
        max_connections: int = 100,
        max_keepalive_connections: int = 20,
    ) -> None:
        self._ssrf_policy = ssrf_policy
        backend = SsrfPinnedAsyncNetworkBackend(ssrf_policy=ssrf_policy, resolver=resolver)
        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=ssl_context or ssl.create_default_context(),
            network_backend=backend,
            max_connections=max_connections,
            max_keepalive_connections=max_keepalive_connections,
            keepalive_expiry=5.0,
        )

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if request.url.username or request.url.password:
            raise SsrfPinnedConnectionError(
                ValidationError(
                    code="SSRF_BLOCKED",
                    message="Embedded URL credentials (userinfo) are forbidden by outbound SSRF policy.",
                    remediation_hint="Remove user:pass@ from the endpoint URL and use secret_store credentials.",
                )
            )
        allowed_schemes = ("https", "http") if self._ssrf_policy.allow_http else ("https",)
        if request.url.scheme.lower() not in allowed_schemes:
            raise SsrfPinnedConnectionError(
                ValidationError(
                    code="SSRF_BLOCKED",
                    message=(
                        f"URL scheme '{request.url.scheme}' is not permitted "
                        f"(allowed: {', '.join(allowed_schemes)})."
                    ),
                    remediation_hint="Use HTTPS for outbound endpoints.",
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
        with map_httpcore_exceptions():
            core_resp = await self._pool.handle_async_request(core_req)
        return httpx.Response(
            status_code=core_resp.status,
            headers=core_resp.headers,
            stream=_CoreResponseByteStream(core_resp),
            extensions=core_resp.extensions,
        )

    async def aclose(self) -> None:
        await self._pool.aclose()


def build_ssrf_pinned_http_client(
    *,
    ssrf_policy: SsrfPolicy,
    ssl_context: ssl.SSLContext | None = None,
    resolver: AsyncHostResolverPort | HostResolverPort | None = None,
    timeout_seconds: float = 10.0,
    max_connections: int = 64,
    max_keepalive_connections: int = 16,
) -> httpx.AsyncClient:
    """Build an IP-pinned, proxy-isolated, no-redirect ``httpx.AsyncClient``."""
    transport = SsrfPinnedAsyncTransport(
        ssrf_policy=ssrf_policy,
        ssl_context=ssl_context,
        resolver=resolver,
        max_connections=max_connections,
        max_keepalive_connections=max_keepalive_connections,
    )
    return httpx.AsyncClient(
        transport=transport,
        timeout=timeout_seconds,
        trust_env=False,
        follow_redirects=False,
    )


async def read_bounded_response_bytes(
    response: httpx.Response,
    *,
    max_bytes: int,
) -> bytes:
    """Stream response bytes with bounded chunk size and pre-extend memory cap (anti-gzip-bomb)."""
    content_length_raw = response.headers.get("content-length")
    if content_length_raw is not None:
        try:
            declared = int(content_length_raw.strip())
        except ValueError:
            declared = -1
        if declared > max_bytes:
            raise ResponseTooLargeError(max_bytes)

    buffer = bytearray()
    chunk_size = min(65_536, max_bytes)
    async for chunk in response.aiter_bytes(chunk_size=chunk_size):
        if len(buffer) + len(chunk) > max_bytes:
            raise ResponseTooLargeError(max_bytes)
        buffer.extend(chunk)
    return bytes(buffer)


__all__ = [
    "DEFAULT_MAX_RESPONSE_BYTES",
    "ResponseTooLargeError",
    "SocketOption",
    "SsrfPinnedAsyncNetworkBackend",
    "SsrfPinnedAsyncTransport",
    "SsrfPinnedConnectionError",
    "build_ssrf_pinned_http_client",
    "find_ssl_error",
    "map_httpcore_exceptions",
    "read_bounded_response_bytes",
]
