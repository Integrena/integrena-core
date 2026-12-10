"""Hardened async HTTP REST client composing IP-pinned SSRF, OAuth2, mTLS, retry & circuit breaker."""

from __future__ import annotations

import asyncio
import math
import random
import ssl
import time
from collections.abc import Awaitable, Callable, Mapping

import httpx
import structlog

from connectors.ports.outbound import HttpClientPort, HttpResponseSnapshot
from connectors.transports.http_circuit_breaker import CircuitPermit, EndpointCircuitBreaker
from connectors.transports.http_error_classifier import DEFAULT_MAX_RATE_LIMIT_WAIT_SECONDS
from connectors.transports.http_oauth2 import (
    OAuth2ClientCredentialsConfig,
    OAuth2SingleFlightTokenManager,
)
from connectors.transports.http_retry import (
    IDEMPOTENT_HTTP_METHODS,
    PRE_SEND_NETWORK_EXCEPTIONS,
    TRANSIENT_NETWORK_EXCEPTIONS,
    HttpRetryPolicy,
    parse_rate_limit_headers,
    parse_retry_after_seconds,
)
from connectors.transports.http_ssrf import (
    DEFAULT_MAX_RESPONSE_BYTES,
    ResponseTooLargeError,
    SsrfPinnedAsyncTransport,
    SsrfPinnedConnectionError,
    find_ssl_error,
    read_bounded_response_bytes,
)
from connectors.transports.http_tls import (
    MtlsConfig,
    build_default_tls_context,
    build_mtls_ssl_context,
)
from security import (
    AsyncHostResolverPort,
    HostResolverPort,
    SsrfPolicy,
    sanitize_url_for_logging,
    scrub_string_value,
    validate_target_url_async,
)
from seedwork import (
    DomainError,
    JsonDict,
    PayloadTooLargeError,
    Result,
    TransientError,
    UpstreamFailureError,
    ValidationError,
)

logger = structlog.get_logger(__name__)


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
        oauth2_mtls_config: MtlsConfig | None = None,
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
            else build_default_tls_context()
        )
        effective_transport: httpx.AsyncBaseTransport = (
            transport
            if transport is not None
            else SsrfPinnedAsyncTransport(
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
        self._oauth2_client: httpx.AsyncClient | None = None
        if oauth2_config is not None:
            if transport is not None:
                oauth2_http_client = self._client
            else:
                # Isolate OAuth2 IdP TLS context from target endpoint mTLS client certificates.
                oauth2_ssl = (
                    build_mtls_ssl_context(oauth2_mtls_config)
                    if oauth2_mtls_config is not None
                    else build_default_tls_context()
                )
                oauth2_transport = SsrfPinnedAsyncTransport(
                    ssl_context=oauth2_ssl,
                    ssrf_policy=self._ssrf_policy,
                    resolver=self._resolver,
                )
                self._oauth2_client = httpx.AsyncClient(
                    timeout=httpx.Timeout(timeout_seconds),
                    transport=oauth2_transport,
                    follow_redirects=False,
                )
                oauth2_http_client = self._oauth2_client
            self._oauth2: OAuth2SingleFlightTokenManager | None = OAuth2SingleFlightTokenManager(
                oauth2_config,
                http_client=oauth2_http_client,
                ssrf_policy=self._ssrf_policy,
                resolver=self._resolver,
                clock=clock,
            )
        else:
            self._oauth2 = None

    @property
    def circuit_breaker(self) -> EndpointCircuitBreaker:
        return self._circuit_breaker

    async def aclose(self) -> None:
        try:
            await self._client.aclose()
        finally:
            if self._oauth2_client is not None:
                await self._oauth2_client.aclose()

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

    @staticmethod
    def _build_tls_error(
        *,
        upper_method: str,
        safe_url: str,
        err: BaseException,
    ) -> DomainError:
        safe_err = scrub_string_value(str(err))
        logger.error("http_tls_error", method=upper_method, url=safe_url, error=safe_err)
        return UpstreamFailureError(
            code="HTTP_TLS_ERROR",
            message=f"TLS/mTLS handshake failed for {safe_url}: {safe_err}",
            remediation_hint="Verify CA bundle, server certificate SAN, and mTLS client key.",
        )

    async def _fail_with_breaker(
        self,
        domain_error: DomainError,
        *,
        permit: CircuitPermit,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        await self._circuit_breaker.record_failure(permit)
        return Result.fail(domain_error)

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
                ValidationError(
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
                TransientError(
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
                    outcome_recorded = True
                    return await self._fail_with_breaker(tok_res.unwrap_err(), permit=permit)
                used_token = tok_res.unwrap()
                req_headers["Authorization"] = f"Bearer {used_token}"

            upper_method = method.upper()
            is_idempotent = upper_method in IDEMPOTENT_HTTP_METHODS
            backoff_attempt = 0
            total_attempts = 0

            while True:
                attempt_content = content_factory() if content_factory is not None else content
                total_attempts += 1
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
                        body_bytes = await read_bounded_response_bytes(
                            response, max_bytes=self._max_response_bytes
                        )
                except SsrfPinnedConnectionError as exc:
                    outcome_recorded = True
                    return await self._fail_with_breaker(exc.domain_error, permit=permit)
                except ResponseTooLargeError:
                    outcome_recorded = True
                    logger.error(
                        "http_response_too_large",
                        method=upper_method,
                        url=safe_url,
                        max_bytes=self._max_response_bytes,
                    )
                    return await self._fail_with_breaker(
                        PayloadTooLargeError(
                            code="HTTP_RESPONSE_TOO_LARGE",
                            message=(
                                f"Outbound {upper_method} response exceeded limit of "
                                f"{self._max_response_bytes} bytes."
                            ),
                            remediation_hint="Use Claim-Check or streaming downloads for large payloads.",
                        ),
                        permit=permit,
                    )
                except ssl.SSLError as exc:
                    outcome_recorded = True
                    return await self._fail_with_breaker(
                        self._build_tls_error(
                            upper_method=upper_method, safe_url=safe_url, err=exc
                        ),
                        permit=permit,
                    )
                except TRANSIENT_NETWORK_EXCEPTIONS as exc:
                    ssl_cause = find_ssl_error(exc)
                    if ssl_cause is not None:
                        outcome_recorded = True
                        return await self._fail_with_breaker(
                            self._build_tls_error(
                                upper_method=upper_method, safe_url=safe_url, err=ssl_cause
                            ),
                            permit=permit,
                        )
                    safe_err = scrub_string_value(str(exc))
                    if not is_idempotent and not isinstance(exc, PRE_SEND_NETWORK_EXCEPTIONS):
                        outcome_recorded = True
                        logger.error(
                            "http_non_idempotent_post_send_error",
                            method=upper_method,
                            url=safe_url,
                            error=safe_err,
                        )
                        return await self._fail_with_breaker(
                            UpstreamFailureError(
                                code="HTTP_TRANSPORT_ERROR",
                                message=f"Outbound {upper_method} failed after send: {safe_err}",
                                remediation_hint="Check delivery_ledger before retrying to prevent duplicate side effects.",
                            ),
                            permit=permit,
                        )
                    if backoff_attempt >= self._retry_policy.max_retries:
                        outcome_recorded = True
                        logger.error(
                            "http_network_retries_exhausted",
                            method=upper_method,
                            url=safe_url,
                            attempts=total_attempts,
                            error=safe_err,
                        )
                        return await self._fail_with_breaker(
                            TransientError(
                                code="HTTP_TRANSPORT_ERROR",
                                message=f"Outbound {upper_method} failed after {total_attempts} attempts: {safe_err}",
                                remediation_hint="Inspect network connectivity / VPN / PrivateLink health.",
                            ),
                            permit=permit,
                        )
                    wait_s = self._compute_backoff_seconds(backoff_attempt)
                    if wait_s > self._retry_policy.max_inline_wait_seconds:
                        outcome_recorded = True
                        return await self._fail_with_breaker(
                            TransientError(
                                code="HTTP_TRANSPORT_ERROR",
                                message=(
                                    f"Outbound {upper_method} backoff ({wait_s:.1f}s) deferred "
                                    f"to workflow retry: {safe_err}"
                                ),
                                remediation_hint="Let Temporal activity retry handle extended backoff.",
                            ),
                            permit=permit,
                        )
                    logger.warning(
                        "http_network_retrying",
                        method=upper_method,
                        url=safe_url,
                        attempt=total_attempts,
                        wait_seconds=round(wait_s, 3),
                    )
                    await self._wait(wait_s)
                    backoff_attempt += 1
                    continue
                except httpx.HTTPError as exc:
                    outcome_recorded = True
                    ssl_cause = find_ssl_error(exc)
                    if ssl_cause is not None:
                        return await self._fail_with_breaker(
                            self._build_tls_error(
                                upper_method=upper_method, safe_url=safe_url, err=ssl_cause
                            ),
                            permit=permit,
                        )
                    safe_err = scrub_string_value(str(exc))
                    logger.error(
                        "http_transport_error",
                        method=upper_method,
                        url=safe_url,
                        error=safe_err,
                    )
                    if not is_idempotent:
                        return await self._fail_with_breaker(
                            UpstreamFailureError(
                                code="HTTP_TRANSPORT_ERROR",
                                message=(
                                    f"Non-idempotent {upper_method} HTTP error after transmission "
                                    f"(not retried to prevent duplicate execution): {safe_err}"
                                ),
                                remediation_hint="Inspect downstream ledger before replaying.",
                            ),
                            permit=permit,
                        )
                    return await self._fail_with_breaker(
                        TransientError(
                            code="HTTP_TRANSPORT_ERROR",
                            message=f"Outbound HTTP error: {safe_err}",
                            remediation_hint="Inspect TLS certificates and request formatting.",
                        ),
                        permit=permit,
                    )

                if status_code == 401 and self._oauth2 is not None and not refreshed_once:
                    refreshed_once = True
                    tok_res = await self._oauth2.refresh_if_unchanged(used_token or "")
                    if tok_res.is_err:
                        outcome_recorded = True
                        return await self._fail_with_breaker(tok_res.unwrap_err(), permit=permit)
                    used_token = tok_res.unwrap()
                    req_headers["Authorization"] = f"Bearer {used_token}"
                    continue

                if status_code == 429:
                    retry_after_s = parse_rate_limit_headers(
                        resp_headers,
                        max_wait_seconds=DEFAULT_MAX_RATE_LIMIT_WAIT_SECONDS,
                    )
                elif status_code == 503:
                    retry_after_header = next(
                        (
                            v.strip()
                            for k, v in resp_headers.items()
                            if k.lower() == "retry-after" and v.strip()
                        ),
                        None,
                    )
                    retry_after_s = parse_retry_after_seconds(
                        retry_after_header,
                        max_wait_seconds=DEFAULT_MAX_RATE_LIMIT_WAIT_SECONDS,
                    )
                else:
                    retry_after_s = None

                if status_code in self._retry_policy.transient_status_codes:
                    safe_non_idempotent = status_code == 429 or (
                        status_code == 503 and retry_after_s is not None
                    )
                    can_retry = (is_idempotent or safe_non_idempotent) and (
                        backoff_attempt < self._retry_policy.max_retries
                    )
                    if can_retry:
                        wait_s = (
                            retry_after_s
                            if retry_after_s is not None
                            else self._compute_backoff_seconds(backoff_attempt)
                        )
                        if wait_s <= self._retry_policy.max_inline_wait_seconds:
                            logger.warning(
                                "http_transient_status_retrying",
                                method=upper_method,
                                url=safe_url,
                                status_code=status_code,
                                attempt=total_attempts,
                                wait_seconds=round(wait_s, 3),
                            )
                            await self._wait(wait_s)
                            backoff_attempt += 1
                            continue

                # HTTP 429 is explicit rate-limit backpressure (handled by Retry-After / Temporal
                # next_retry_delay), not a downstream server outage — only trip breaker on 5xx.
                if status_code >= 500:
                    await self._circuit_breaker.record_failure(permit)
                else:
                    await self._circuit_breaker.record_success(permit)
                outcome_recorded = True

                return Result.ok(
                    HttpResponseSnapshot(
                        status_code=status_code,
                        headers=resp_headers,
                        body_bytes=body_bytes,
                        url=resp_url,
                        attempts=total_attempts,
                        retry_after_seconds=retry_after_s,
                    )
                )
        except BaseException:
            if permit.is_half_open_probe and not outcome_recorded:
                await asyncio.shield(self._circuit_breaker.release_probe(permit))
            raise


__all__ = ["ResilientHttpClient"]
