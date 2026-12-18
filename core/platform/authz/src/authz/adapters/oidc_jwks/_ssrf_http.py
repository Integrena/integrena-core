"""IP-pinned SSRF-safe httpx transport and bounded JSON fetcher for OIDC discovery & JWKS."""

from __future__ import annotations

import json
import ssl
from collections.abc import AsyncIterator, Iterable
from urllib.parse import urlparse

import httpcore
import httpx
import structlog

from authz.domain import TrustedIssuerDTO
from security import (
    AsyncHostResolverPort,
    HostResolverPort,
    SsrfPolicy,
    sanitize_url_for_logging,
    scrub_string_value,
    validate_target_url_async,
)
from seedwork import DomainError, Result, TransientError, ValidationError

logger = structlog.get_logger(__name__)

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
            ValidationError(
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


class OidcSsrfPinnedTransport(httpx.AsyncBaseTransport):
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
                ValidationError(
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


async def read_bounded_bytes(response: httpx.Response, *, max_bytes: int) -> bytes:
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


def headers_for_url(issuer: TrustedIssuerDTO, target_url: str) -> dict[str, str]:
    if not issuer.host_header_override:
        return {}
    # Never leak Host header override onto cross-host CDN/IdP JWKS endpoints.
    if urlparse(target_url).netloc == urlparse(issuer.issuer_url).netloc:
        return {"Host": issuer.host_header_override}
    return {}


async def fetch_oidc_json_bounded(
    *,
    http_client: httpx.AsyncClient,
    ssrf_policy: SsrfPolicy,
    resolver: AsyncHostResolverPort | HostResolverPort | None,
    url: str,
    issuer: TrustedIssuerDTO,
    max_bytes: int,
    label: str,
) -> Result[object, DomainError]:
    ssrf_res = await validate_target_url_async(url, policy=ssrf_policy, resolver=resolver)
    if ssrf_res.is_err:
        logger.error(
            "oidc_egress_ssrf_blocked",
            label=label,
            url=sanitize_url_for_logging(url),
            error=ssrf_res.unwrap_err().message,
        )
        return Result.fail(
            TransientError(
                code="OIDC_JWKS_UNAVAILABLE",
                message=f"OIDC {label} endpoint blocked by egress SSRF policy.",
                remediation_hint="Verify INTEGRENA_OIDC_ISSUER_URL and INTEGRENA_OIDC_JWKS_URI.",
            )
        )
    headers = headers_for_url(issuer, url)
    try:
        async with http_client.stream("GET", url, headers=headers, follow_redirects=False) as resp:
            resp.raise_for_status()
            raw_bytes = await read_bounded_bytes(resp, max_bytes=max_bytes)
        return Result.ok(json.loads(raw_bytes.decode("utf-8")))
    except _OidcSsrfError as exc:
        logger.error(
            "oidc_egress_ssrf_blocked",
            label=label,
            url=sanitize_url_for_logging(url),
            error=exc.domain_error.message,
        )
        return Result.fail(
            TransientError(
                code="OIDC_JWKS_UNAVAILABLE",
                message=f"OIDC {label} TCP connect blocked by SSRF policy.",
                remediation_hint="Verify OIDC issuer/JWKS DNS resolution and SSRF policy.",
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
            TransientError(
                code="OIDC_JWKS_UNAVAILABLE",
                message=f"OIDC {label} response exceeded {max_bytes} byte safety ceiling.",
                remediation_hint="Verify OIDC endpoint configuration.",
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
            TransientError(
                code="OIDC_JWKS_UNAVAILABLE",
                message=f"OIDC {label} could not be fetched.",
                remediation_hint="Verify IdP connectivity and INTEGRENA_OIDC_JWKS_URI.",
            )
        )
