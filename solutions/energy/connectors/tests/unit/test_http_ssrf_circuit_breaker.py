"""SRP unit tests for HTTP retry helpers, SSRF-pinned backend, and endpoint circuit breaker."""

from __future__ import annotations

import asyncio
import ipaddress
import ssl
from datetime import UTC, datetime

import httpcore
import httpx
import pytest

from http_client import (
    CircuitBreakerConfig,
    CircuitState,
    EndpointCircuitBreaker,
    ResilientHttpClient,
    SsrfPinnedAsyncNetworkBackend,
    is_retryable_transport_error,
    parse_retry_after_seconds,
)
from security import SsrfPolicy
from security.http_ssrf import SsrfPinnedConnectionError, map_httpcore_exceptions
from seedwork import TransientError, UpstreamFailureError

from ._transport_ledger_fakes import (
    DualStackBackend,
    DummyAsyncNetworkStream,
    StaticResolver,
)


@pytest.mark.unit
def test_retry_after_parser_clamps_seconds_http_dates() -> None:
    assert parse_retry_after_seconds("15", max_wait_seconds=60.0) == 15.0
    assert parse_retry_after_seconds("120", max_wait_seconds=60.0) == 60.0
    assert (
        parse_retry_after_seconds(
            "Sun, 01 Nov 2026 00:00:30 GMT",
            now_utc=datetime(2026, 11, 1, 0, 0, 0, tzinfo=UTC),
            max_wait_seconds=60.0,
        )
        == 30.0
    )
    assert parse_retry_after_seconds("not-a-date") is None
    assert parse_retry_after_seconds(None) is None


@pytest.mark.unit
def test_is_retryable_transport_error_includes_oauth2_fetch_failure() -> None:
    for code in ("HTTP_TRANSPORT_ERROR", "CIRCUIT_BREAKER_OPEN", "OAUTH2_TOKEN_FETCH_FAILED"):
        assert is_retryable_transport_error(
            TransientError(code=code, message="err", remediation_hint="retry")
        )
    assert not is_retryable_transport_error(
        UpstreamFailureError(code="HTTP_TLS_ERROR", message="tls", remediation_hint="fix cert")
    )


@pytest.mark.unit
def test_map_httpcore_exceptions_translates_timeouts_unwraps_ssl_errors() -> None:
    with pytest.raises(httpx.ConnectTimeout), map_httpcore_exceptions():
        raise httpcore.ConnectTimeout("timed out")

    ssl_cause = ssl.SSLCertVerificationError("cert expired")
    with pytest.raises(ssl.SSLError) as exc_info, map_httpcore_exceptions():
        raise httpcore.ConnectError("tls failed") from ssl_cause
    assert exc_info.value is ssl_cause


@pytest.mark.unit
async def test_ssrf_pinned_backend_falls_back_across_dual_stack_ips() -> None:
    inner = DualStackBackend(fail_hosts={"2606:2800:220:1:248:1893:25c8:1946"})
    resolver = StaticResolver(
        {
            "dual.utility.example": (
                ipaddress.ip_address("2606:2800:220:1:248:1893:25c8:1946"),
                ipaddress.ip_address("93.184.216.34"),
            )
        }
    )
    backend = SsrfPinnedAsyncNetworkBackend(
        ssrf_policy=SsrfPolicy(),
        resolver=resolver,
        inner=inner,
    )
    stream = await backend.connect_tcp("dual.utility.example", 443)
    assert isinstance(stream, DummyAsyncNetworkStream)
    assert inner.attempted_hosts == ["2606:2800:220:1:248:1893:25c8:1946", "93.184.216.34"]


@pytest.mark.unit
async def test_ssrf_pinned_backend_blocks_imds_unix_sockets() -> None:
    backend = SsrfPinnedAsyncNetworkBackend(
        ssrf_policy=SsrfPolicy(),
        resolver=StaticResolver(),
    )
    with pytest.raises(SsrfPinnedConnectionError, match="restricted IP"):
        await backend.connect_tcp("imds.evil.example", 443)
    with pytest.raises(SsrfPinnedConnectionError, match="Unix domain socket"):
        await backend.connect_unix_socket("/var/run/docker.sock")


@pytest.mark.unit
async def test_circuit_breaker_isolates_closed_cancellations_open_timer() -> None:
    def _state(breaker: EndpointCircuitBreaker) -> CircuitState:
        return breaker.state

    now = [100.0]
    cb = EndpointCircuitBreaker(
        CircuitBreakerConfig(failure_threshold=1, recovery_timeout_seconds=10.0),
        clock=lambda: now[0],
    )
    closed_permit = await cb.acquire_permit()
    assert closed_permit.allowed is True
    assert closed_permit.is_half_open_probe is False

    await cb.record_failure()
    assert _state(cb) is CircuitState.OPEN
    # Late failure while already OPEN must NOT push out recovery timer (M6)
    now[0] = 108.0
    await cb.record_failure()
    now[0] = 111.0

    probe_permit = await cb.acquire_permit()
    assert probe_permit.allowed is True
    assert probe_permit.is_half_open_probe is True
    assert _state(cb) is CircuitState.HALF_OPEN

    # Older CLOSED permit has is_half_open_probe=False, so caller does NOT release HALF_OPEN slot
    if closed_permit.is_half_open_probe:
        await cb.release_probe()
    assert (await cb.acquire_permit()).allowed is False

    # Releasing the HALF_OPEN probe permit frees it cleanly
    if probe_permit.is_half_open_probe:
        await cb.release_probe(probe_permit)
    next_probe = await cb.acquire_permit()
    assert next_probe.allowed is True
    await cb.record_success(next_probe)
    assert _state(cb) is CircuitState.CLOSED


@pytest.mark.unit
async def test_circuit_breaker_ignores_stale_permit_success_when_open() -> None:
    now = [100.0]
    cb = EndpointCircuitBreaker(
        CircuitBreakerConfig(failure_threshold=1, recovery_timeout_seconds=10.0),
        clock=lambda: now[0],
    )
    stale_closed_permit = await cb.acquire_permit()
    failing_permit = await cb.acquire_permit()
    await cb.record_failure(failing_permit)
    assert cb.state is CircuitState.OPEN

    # Stale pre-OPEN permit completing late MUST NOT close the OPEN circuit!
    await cb.record_success(stale_closed_permit)
    assert cb.state is CircuitState.OPEN


@pytest.mark.unit
async def test_circuit_breaker_releases_half_open_probe_on_task_cancel() -> None:
    def _state(breaker: EndpointCircuitBreaker) -> CircuitState:
        return breaker.state

    now = [100.0]
    cb = EndpointCircuitBreaker(
        CircuitBreakerConfig(failure_threshold=1, recovery_timeout_seconds=10.0),
        clock=lambda: now[0],
    )
    await cb.record_failure()
    now[0] += 11.0
    started = asyncio.Event()

    class _SlowTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            _ = request
            started.set()
            await asyncio.sleep(10.0)
            return httpx.Response(200)

    async with ResilientHttpClient(
        resolver=StaticResolver(),
        circuit_breaker=cb,
        transport=_SlowTransport(),
    ) as client:
        task = asyncio.create_task(client.request("GET", "https://hes.utility.example/ping"))
        await started.wait()
        assert _state(cb) is CircuitState.HALF_OPEN
        assert (await cb.acquire_permit()).allowed is False

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert (await cb.acquire_permit()).allowed is True
        await cb.record_success()
        assert _state(cb) is CircuitState.CLOSED
