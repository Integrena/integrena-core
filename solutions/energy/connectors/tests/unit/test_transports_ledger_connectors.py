"""SRP unit tests for hardened transports, Two-Phase Delivery Ledger, and outbound connectors."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import ipaddress
import json
import ssl
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpcore
import httpx
import pytest

from delivery_ledger import (
    DeliveryClaimOutcome,
    DeliveryClaimResult,
    DeliveryExecutionRequest,
    DeliveryLedgerEntry,
    DeliveryStatus,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
    IdempotencyPayloadMismatchError,
    TwoPhaseDeliveryExecutor,
)
from energy_canonical import (
    DeliverySourceRefType,
    DeviceCommandType,
    GemEntityType,
    HesVendor,
    InboundMeterEvent,
    MeterAsset,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    ServiceOrder,
    ServiceOrderType,
    TargetSystem,
    WorkOrder,
)
from energy_connectors.enterprise import (
    ItronEeMdmEgressAdapter,
    OmsHttpPublisher,
    OracleMdmEgressAdapter,
    SapIsuErpConnector,
)
from energy_connectors.hes import (
    HesConnectorRegistry,
    ItronOpenWayHesConnector,
    LandisGyrHesConnector,
    SensusFlexNetHesConnector,
    SiemensEnergyIpHesConnector,
    ZonosHesConnector,
)
from energy_connectors.ports import (
    BatchDeliveryMetadata,
    DeviceControlCommand,
    HesSliceDispatchSpec,
)
from entity_map import GlobalEntityMapEntry
from http_client import (
    CircuitBreakerConfig,
    CircuitState,
    EndpointCircuitBreaker,
    HttpRetryPolicy,
    OAuth2ClientCredentialsConfig,
    ResilientHttpClient,
    SoapElement,
    SoapMtlsClient,
    SoapVersion,
    SsrfPinnedAsyncNetworkBackend,
    WsSecurityPasswordMode,
    WsSecurityUsernameToken,
    build_soap_envelope_bytes,
    encode_inline_xml_safe_or_base64,
    inspect_soap_vendor_body,
    is_retryable_transport_error,
    parse_retry_after_seconds,
    parse_soap_response_bytes,
    validate_endpoint_url_format,
    validate_reserved_headers,
)
from security import REDACTED_VALUE, IpAddress, SsrfPolicy
from security.http_ssrf import (
    SocketOption,
    SsrfPinnedConnectionError,
    map_httpcore_exceptions,
)
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    NotFoundError,
    Result,
    TransientError,
    UpstreamFailureError,
)
from storage import (
    ClaimCheckEnvelope,
    ClaimCheckMode,
    StorageLayer,
)
from storage.adapters import ObstoreObjectStorage
from storage.claim_check import ClaimCheckRouter


class _StaticResolver:
    def __init__(self, overrides: Mapping[str, tuple[IpAddress, ...]] | None = None) -> None:
        self._overrides = dict(overrides or {})

    def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]:
        if hostname in self._overrides:
            return self._overrides[hostname]
        if hostname == "imds.evil.example":
            return (ipaddress.ip_address("169.254.169.254"),)
        return (ipaddress.ip_address("93.184.216.34"),)


class _InMemoryDeliveryLedgerRepo:
    def __init__(self) -> None:
        self.by_key: dict[str, DeliveryLedgerEntry] = {}
        self.by_id: dict[str, DeliveryLedgerEntry] = {}

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        return self.by_id.get(delivery_id)

    async def get_by_idempotency_key(self, idempotency_key: str) -> DeliveryLedgerEntry | None:
        return self.by_key.get(idempotency_key)

    async def list_by_source_ref(
        self,
        *,
        source_ref_type: str,
        source_ref_id: str,
        limit: int = 500,
    ) -> Sequence[DeliveryLedgerEntry]:
        clean_type = str(source_ref_type).strip().upper()
        return [
            e
            for e in self.by_key.values()
            if e.source_ref_type == clean_type and e.source_ref_id == source_ref_id
        ][:limit]

    async def claim_in_flight(
        self,
        entry: DeliveryLedgerEntry,
        *,
        now_utc: datetime | None = None,
    ) -> Result[DeliveryClaimResult, DomainError]:
        current = (now_utc or entry.created_at_utc).astimezone(UTC)
        existing = self.by_key.get(entry.idempotency_key)
        if existing is None:
            self.by_key[entry.idempotency_key] = entry
            self.by_id[entry.id] = entry
            return Result.ok(
                DeliveryClaimResult(entry=entry, outcome=DeliveryClaimOutcome.CLAIMED_NEW)
            )
        if existing.payload_sha256 != entry.payload_sha256:
            return Result.fail(
                IdempotencyPayloadMismatchError(
                    code="IDEMPOTENCY_KEY_PAYLOAD_MISMATCH",
                    message="payload mismatch",
                    remediation_hint="use new key",
                )
            )
        if existing.status is DeliveryStatus.DELIVERED:
            return Result.ok(
                DeliveryClaimResult(entry=existing, outcome=DeliveryClaimOutcome.ALREADY_DELIVERED)
            )
        if existing.status is DeliveryStatus.IN_FLIGHT:
            outcome = (
                DeliveryClaimOutcome.STALE_IN_FLIGHT_REQUIRES_RECONCILIATION
                if existing.is_lease_expired(now_utc=current)
                else DeliveryClaimOutcome.ALREADY_IN_FLIGHT
            )
            return Result.ok(DeliveryClaimResult(entry=existing, outcome=outcome))
        reclaimed = existing.reclaim_in_flight(
            claimed_at_utc=current,
            request_payload_json=entry.request_payload_json,
            outbound_payload_uri=entry.outbound_payload_uri,
        ).unwrap()
        self.by_key[reclaimed.idempotency_key] = reclaimed
        self.by_id[reclaimed.id] = reclaimed
        return Result.ok(
            DeliveryClaimResult(
                entry=reclaimed, outcome=DeliveryClaimOutcome.RECLAIMED_AFTER_FAILURE
            )
        )

    async def update_final(
        self, entry: DeliveryLedgerEntry
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        existing = self.by_id.get(entry.id)
        if existing is not None and existing.status is DeliveryStatus.DELIVERED:
            return Result.fail(
                ConflictError(
                    code="DELIVERY_ALREADY_FINALIZED",
                    message="already delivered",
                    remediation_hint="immutable",
                )
            )
        self.by_key[entry.idempotency_key] = entry
        self.by_id[entry.id] = entry
        return Result.ok(entry)


class _InMemoryGemRepo:
    def __init__(self, *, fail_upsert: bool = False) -> None:
        self.entries: dict[tuple[str, str, str], GlobalEntityMapEntry] = {}
        self.fail_upsert = fail_upsert

    async def resolve_canonical_id(
        self,
        *,
        entity_type: str,
        external_system: str,
        external_id: str,
    ) -> GlobalEntityMapEntry | None:
        clean_type = str(entity_type).strip().upper()
        for e in self.entries.values():
            if (
                e.entity_type == clean_type
                and e.external_system == external_system
                and e.external_id == external_id
            ):
                return e
        return None

    async def resolve_external_id(
        self,
        *,
        entity_type: str,
        canonical_id: str,
        external_system: str,
    ) -> GlobalEntityMapEntry | None:
        return self.entries.get((str(entity_type).strip().upper(), canonical_id, external_system))

    async def list_for_canonical(
        self,
        *,
        entity_type: str,
        canonical_id: str,
    ) -> Sequence[GlobalEntityMapEntry]:
        clean_type = str(entity_type).strip().upper()
        return [
            e
            for e in self.entries.values()
            if e.entity_type == clean_type and e.canonical_id == canonical_id
        ]

    async def upsert(
        self, entry: GlobalEntityMapEntry
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        if self.fail_upsert:
            return Result.fail(
                ConflictError(
                    code="GEM_CONFLICT",
                    message="simulated post-delivery GEM failure",
                    remediation_hint="reconcile",
                )
            )
        key = (entry.entity_type, entry.canonical_id, entry.external_system)
        existing = self.entries.get(key)
        if existing is not None and existing.external_id != entry.external_id:
            return Result.fail(
                ConflictError(
                    code="GEM_EXTERNAL_ID_IMMUTABLE",
                    message=(
                        f"Existing external_id '{existing.external_id}' cannot be silently "
                        f"overwritten with '{entry.external_id}'."
                    ),
                    remediation_hint="Use reassign_external_id().",
                )
            )
        self.entries[key] = entry
        return Result.ok(entry)

    async def reassign_external_id(
        self,
        *,
        entity_type: str,
        canonical_id: str,
        external_system: str,
        new_external_id: str,
        updated_at_utc: datetime,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        clean_type = str(entity_type).strip().upper()
        existing = self.entries.get((clean_type, canonical_id, external_system))
        if existing is None:
            return Result.fail(
                NotFoundError(code="GEM_NOT_FOUND", message="missing", remediation_hint="upsert")
            )
        updated = existing.with_reassigned_external_id(
            new_external_id=new_external_id, updated_at_utc=updated_at_utc
        ).unwrap()
        self.entries[(clean_type, canonical_id, external_system)] = updated
        return Result.ok(updated)


class _DummyAsyncNetworkStream(httpcore.AsyncNetworkStream):
    async def read(
        self,
        max_bytes: int,
        timeout: float | None = None,  # noqa: ASYNC109  # Required by httpcore.AsyncNetworkStream LSP signature
    ) -> bytes:
        _ = (max_bytes, timeout)
        return b""

    async def write(
        self,
        buffer: bytes,
        timeout: float | None = None,  # noqa: ASYNC109  # Required by httpcore.AsyncNetworkStream LSP signature
    ) -> None:
        _ = (buffer, timeout)

    async def aclose(self) -> None:
        return None

    async def start_tls(
        self,
        ssl_context: ssl.SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,  # noqa: ASYNC109  # Required by httpcore.AsyncNetworkStream LSP signature
    ) -> httpcore.AsyncNetworkStream:
        _ = (ssl_context, server_hostname, timeout)
        return self

    def get_extra_info(self, info: str) -> object:
        _ = info
        return None


class _DualStackBackend(httpcore.AsyncNetworkBackend):
    def __init__(self, fail_hosts: set[str]) -> None:
        self.attempted_hosts: list[str] = []
        self._fail_hosts = fail_hosts

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,  # noqa: ASYNC109  # Required by httpcore.AsyncNetworkBackend LSP signature
        local_address: str | None = None,
        socket_options: Iterable[SocketOption] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        _ = (port, timeout, local_address, socket_options)
        self.attempted_hosts.append(host)
        if host in self._fail_hosts:
            raise httpcore.ConnectError(f"unreachable {host}")
        return _DummyAsyncNetworkStream()

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,  # noqa: ASYNC109  # Required by httpcore.AsyncNetworkBackend LSP signature
        socket_options: Iterable[SocketOption] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        _ = (path, timeout, socket_options)
        raise httpcore.ConnectError("unix disabled")

    async def sleep(self, seconds: float) -> None:
        _ = seconds


def _utc(hour: int = 0) -> datetime:
    return datetime(2026, 11, 1, hour, 0, tzinfo=UTC)


# ---------------------------------------------------------------------------
# HTTP / Circuit Breaker / OAuth2 / SSRF-Pinned Transport Tests
# ---------------------------------------------------------------------------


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
    inner = _DualStackBackend(fail_hosts={"2606:2800:220:1:248:1893:25c8:1946"})
    resolver = _StaticResolver(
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
    assert isinstance(stream, _DummyAsyncNetworkStream)
    assert inner.attempted_hosts == ["2606:2800:220:1:248:1893:25c8:1946", "93.184.216.34"]


@pytest.mark.unit
async def test_ssrf_pinned_backend_blocks_imds_unix_sockets() -> None:
    backend = SsrfPinnedAsyncNetworkBackend(
        ssrf_policy=SsrfPolicy(),
        resolver=_StaticResolver(),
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
async def test_resilient_http_client_oauth2_tls_failure_maps_to_non_retryable_tls_error() -> None:
    def _tls_fail(req: httpx.Request) -> httpx.Response:
        cause = ssl.SSLCertVerificationError("idp cert expired")
        raise httpx.ConnectError("TLS handshake failed", request=req) from cause

    async with ResilientHttpClient(
        resolver=_StaticResolver(),
        oauth2_config=OAuth2ClientCredentialsConfig(
            token_url="https://auth.utility.example/oauth/token",
            client_id="integrena",
            client_secret="super-secret",
        ),
        transport=httpx.MockTransport(_tls_fail),
    ) as client:
        res = await client.request("GET", "https://hes.utility.example/api")
    err = res.unwrap_err()
    assert err.code == "HTTP_TLS_ERROR"
    assert err.retryable is False


@pytest.mark.unit
async def test_resilient_http_client_oauth2_503_marks_error_retryable() -> None:
    async with ResilientHttpClient(
        resolver=_StaticResolver(),
        oauth2_config=OAuth2ClientCredentialsConfig(
            token_url="https://auth.utility.example/oauth/token",
            client_id="integrena",
            client_secret="super-secret",
        ),
        transport=httpx.MockTransport(lambda req: httpx.Response(503, text="idp overloaded")),
    ) as client:
        res = await client.request("GET", "https://hes.utility.example/api")
    err = res.unwrap_err()
    assert err.code == "OAUTH2_TOKEN_REJECTED"
    assert err.retryable is True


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
        resolver=_StaticResolver(),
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


@pytest.mark.unit
async def test_resilient_http_client_blocks_oauth2_ssrf_token_url() -> None:
    async with ResilientHttpClient(
        resolver=_StaticResolver(),
        oauth2_config=OAuth2ClientCredentialsConfig(
            token_url="https://imds.evil.example/oauth/token",
            client_id="integrena",
            client_secret="super-secret",
        ),
        transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"access_token": "x"})),
    ) as client:
        res = await client.request("GET", "https://hes.utility.example/api")
        assert res.unwrap_err().code == "SSRF_BLOCKED"


@pytest.mark.unit
async def test_resilient_http_client_enforces_response_size_cap() -> None:
    async with ResilientHttpClient(
        resolver=_StaticResolver(),
        max_response_bytes=32,
        transport=httpx.MockTransport(lambda req: httpx.Response(200, content=b"A" * 100)),
    ) as client:
        too_big = await client.request("GET", "https://hes.utility.example/big")
        assert too_big.unwrap_err().code == "HTTP_RESPONSE_TOO_LARGE"


@pytest.mark.unit
async def test_resilient_http_client_fails_fast_on_wrapped_tls_error() -> None:
    tls_calls = 0

    def _tls_fail(req: httpx.Request) -> httpx.Response:
        nonlocal tls_calls
        _ = req
        tls_calls += 1
        cause = ssl.SSLCertVerificationError("certificate verify failed")
        raise httpx.ConnectError("TLS handshake failed", request=req) from cause

    async with ResilientHttpClient(
        resolver=_StaticResolver(),
        retry_policy=HttpRetryPolicy(max_retries=3, base_backoff_seconds=0.01, jitter_ratio=0.0),
        transport=httpx.MockTransport(_tls_fail),
    ) as client:
        tls_res = await client.request("GET", "https://hes.utility.example/mtls")
        assert tls_res.unwrap_err().code == "HTTP_TLS_ERROR"
        assert tls_calls == 1


@pytest.mark.unit
async def test_resilient_http_client_refreshes_oauth2_strips_lowercase_auth_retries_429() -> None:
    token_calls = 0
    api_calls = 0
    slept: list[float] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal token_calls, api_calls
        if str(request.url) == "https://auth.utility.example/oauth/token":
            token_calls += 1
            return httpx.Response(
                200, json={"access_token": f"tok-{token_calls}", "expires_in": -5}
            )
        api_calls += 1
        assert request.headers.get_list("authorization") == [
            f"Bearer tok-{1 if api_calls == 1 else 2}"
        ]
        if api_calls == 1:
            return httpx.Response(401, json={"error": "expired"})
        if api_calls == 2:
            return httpx.Response(429, headers={"Retry-After": "2"}, json={"error": "slow down"})
        return httpx.Response(200, json={"requestId": "REQ-42"})

    async def _fake_sleep(sec: float) -> None:
        slept.append(sec)

    async with ResilientHttpClient(
        resolver=_StaticResolver(),
        oauth2_config=OAuth2ClientCredentialsConfig(
            token_url="https://auth.utility.example/oauth/token",
            client_id="integrena",
            client_secret="top-secret-client",
        ),
        retry_policy=HttpRetryPolicy(
            max_retries=3,
            base_backoff_seconds=0.1,
            max_inline_wait_seconds=5.0,
            jitter_ratio=0.0,
        ),
        transport=httpx.MockTransport(_handler),
        sleep_fn=_fake_sleep,
    ) as client:
        res = await client.request(
            "POST",
            "https://hes.utility.example/api",
            headers={"authorization": "Bearer stale-caller-header"},
            json_body={"a": 1},
        )
        assert res.unwrap().status_code == 200
        assert token_calls == 2
        assert api_calls == 3
        assert slept == [2.0]


@pytest.mark.unit
async def test_resilient_http_client_invalidates_revoked_oauth2_token_on_refresh_failure() -> None:
    token_calls = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal token_calls
        if str(request.url) == "https://auth.utility.example/token":
            token_calls += 1
            if token_calls == 1:
                return httpx.Response(200, json={"access_token": "revoked-tok", "expires_in": 3600})
            if token_calls == 2:
                return httpx.Response(503, json={"error": "idp down"})
            return httpx.Response(200, json={"access_token": "fresh-tok", "expires_in": 3600})
        if request.headers.get("Authorization") == "Bearer revoked-tok":
            return httpx.Response(401, json={"error": "revoked"})
        return httpx.Response(200, json={"ok": True})

    async with ResilientHttpClient(
        resolver=_StaticResolver(),
        oauth2_config=OAuth2ClientCredentialsConfig(
            token_url="https://auth.utility.example/token",
            client_id="c",
            client_secret="s",
        ),
        retry_policy=HttpRetryPolicy(max_retries=0),
        transport=httpx.MockTransport(_handler),
    ) as client:
        first = await client.request("GET", "https://hes.utility.example/api")
        assert first.unwrap_err().code == "OAUTH2_TOKEN_REJECTED"
        # Next call MUST NOT reuse revoked-tok; it must re-fetch fresh-tok!
        second = await client.request("GET", "https://hes.utility.example/api")
        assert second.unwrap().status_code == 200
        assert token_calls == 3


@pytest.mark.unit
async def test_resilient_http_client_rejects_ambiguous_body_non_retryable_post_timeout() -> None:
    post_calls = 0

    def _timeout_handler(req: httpx.Request) -> httpx.Response:
        nonlocal post_calls
        post_calls += 1
        raise httpx.ReadTimeout("read timeout", request=req)

    cb = EndpointCircuitBreaker(
        CircuitBreakerConfig(failure_threshold=1, recovery_timeout_seconds=60.0)
    )
    async with ResilientHttpClient(
        resolver=_StaticResolver(),
        circuit_breaker=cb,
        transport=httpx.MockTransport(_timeout_handler),
    ) as client:
        both_err = await client.request(
            "POST",
            "https://hes.utility.example/api",
            json_body={"a": 1},
            content=b"raw",
        )
        assert both_err.unwrap_err().code == "INVALID_HTTP_REQUEST"

        err1 = await client.request("POST", "https://hes.utility.example/cmd", json_body={})
        assert err1.unwrap_err().code == "HTTP_TRANSPORT_ERROR"
        assert post_calls == 1
        err2 = await client.request("GET", "https://hes.utility.example/cmd")
        assert err2.unwrap_err().code == "CIRCUIT_BREAKER_OPEN"


@pytest.mark.unit
async def test_resilient_http_client_rejects_oauth2_invalid_json_url_format_guards() -> None:
    async with ResilientHttpClient(
        resolver=_StaticResolver(),
        oauth2_config=OAuth2ClientCredentialsConfig(
            token_url="https://auth.utility.example/token",
            client_id="c",
            client_secret="s",
        ),
        transport=httpx.MockTransport(lambda req: httpx.Response(200, content=b"not-json")),
    ) as client:
        assert (
            await client.request("GET", "https://hes.utility.example/api")
        ).unwrap_err().code == "OAUTH2_INVALID_RESPONSE"

    assert (
        validate_endpoint_url_format("https://sap.utility.example/")
        == "https://sap.utility.example"
    )
    with pytest.raises(ValueError, match="userinfo"):
        validate_endpoint_url_format("https://u:p@sap.utility.example")
    with pytest.raises(ValueError, match="http or https"):
        validate_endpoint_url_format("ftp://sap.utility.example")
    with pytest.raises(ValueError, match="out of range"):
        validate_endpoint_url_format("https://sap.utility.example:99999")
    assert validate_reserved_headers((("Authorization", "Bearer bad"),)) is not None
    assert validate_reserved_headers((("X-Custom-Header", "ok"),)) is None


# ---------------------------------------------------------------------------
# SOAP 1.1/1.2 + WS-Security + Vendor Body Inspection Tests
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_soap_envelope_builder_supports_nested_elements_rejects_xml_control_chars() -> None:
    digest_env = build_soap_envelope_bytes(
        service_namespace="http://multispeak.example/v4",
        operation_name="InitiateRead",
        body_elements=(
            SoapElement(
                tag="meterIDs",
                children=(
                    SoapElement(tag="meterID", text="MTR-1<safe>"),
                    SoapElement(tag="meterID", text="MTR-2"),
                ),
            ),
        ),
        custom_headers=(SoapElement(tag="MultiSpeakMsgHeader", attributes=(("Version", "4.1"),)),),
        soap_version=SoapVersion.SOAP_1_2,
        ws_security=WsSecurityUsernameToken(
            username="hes_svc",
            password="secret-password",
            password_mode=WsSecurityPasswordMode.PASSWORD_DIGEST,
        ),
    ).unwrap()
    assert b"PasswordDigest" in digest_env
    assert b"secret-password" not in digest_env
    assert b"&lt;safe&gt;" in digest_env
    assert b"MultiSpeakMsgHeader" in digest_env

    # Trailing newline in NCName rejected (C7)
    assert (
        build_soap_envelope_bytes(
            service_namespace="http://multispeak.example/v4",
            operation_name="InitiateRead\n",
        )
        .unwrap_err()
        .code
        == "INVALID_SOAP_XML_NAME"
    )
    # Braces in namespace rejected (C7)
    assert (
        build_soap_envelope_bytes(
            service_namespace="http://bad{ns}",
            operation_name="Ping",
        )
        .unwrap_err()
        .code
        == "INVALID_SOAP_NAMESPACE"
    )
    # XML 1.0 illegal control char rejected cleanly as Result.fail (C7)
    assert (
        build_soap_envelope_bytes(
            service_namespace="http://multispeak.example/v4",
            operation_name="Ping",
            body_fields={"Note": "bad\x00char"},
        )
        .unwrap_err()
        .code
        == "INVALID_SOAP_XML_CHARACTER"
    )
    # Deeply nested SoapElement tree capped at depth 64 (C7)
    deep = SoapElement(tag="leaf", text="x")
    for _ in range(70):
        deep = SoapElement(tag="node", children=(deep,))
    assert (
        build_soap_envelope_bytes(
            service_namespace="http://multispeak.example/v4",
            operation_name="Deep",
            body_elements=(deep,),
        )
        .unwrap_err()
        .code
        == "SOAP_ELEMENT_DEPTH_EXCEEDED"
    )
    # Naive timestamp rejected
    assert (
        build_soap_envelope_bytes(
            service_namespace="http://ns.example",
            operation_name="Ping",
            now_utc=datetime(2026, 11, 1, 0, 0),
        )
        .unwrap_err()
        .code
        == "NAIVE_TIMESTAMP"
    )


@pytest.mark.unit
def test_soap_parser_blocks_utf16_xxe_allows_cdata_inspects_error_codes() -> None:
    utf16_xxe = (
        '<?xml version="1.0" encoding="utf-16"?><!DOCTYPE x [<!ENTITY e "1">]>'
        '<soapenv:Envelope xmlns:soapenv="http://www.w3.org/2003/05/soap-envelope">'
        "<soapenv:Body/></soapenv:Envelope>"
    ).encode("utf-16")
    assert (
        parse_soap_response_bytes(utf16_xxe, status_code=200, headers={}).unwrap_err().code
        == "SOAP_XXE_BLOCKED"
    )
    cdata_ok = (
        b'<soapenv:Envelope xmlns:soapenv="http://www.w3.org/2003/05/soap-envelope">'
        b"<soapenv:Body><Note><![CDATA[Mentioned <!DOCTYPE html> in note]]></Note></soapenv:Body>"
        b"</soapenv:Envelope>"
    )
    assert parse_soap_response_bytes(cdata_ok, status_code=200, headers={}).is_ok
    assert (
        parse_soap_response_bytes(cdata_ok, status_code=200, headers={}, max_response_bytes=10)
        .unwrap_err()
        .code
        == "SOAP_RESPONSE_TOO_LARGE"
    )

    # Case-insensitive errorCode attribute detected and secrets scrubbed (M8)
    err_body = (
        '<Resp xmlns:ms="http://multispeak.org">'
        '<errorObject ms:errorCode="42" errorString="Bad token Bearer supersecret12345" />'
        "</Resp>"
    )
    inspected = inspect_soap_vendor_body(
        err_body,
        error_tag_names=frozenset({"errorobject"}),
        ack_id_tag_names=("transactionID",),
        vendor_error_code="VENDOR_ERR",
        fallback_ack_id="fb",
    )
    assert inspected.unwrap_err().code == "VENDOR_ERR"
    assert "42" in inspected.unwrap_err().message
    assert "supersecret12345" not in inspected.unwrap_err().message


@pytest.mark.unit
async def test_soap_mtls_client_classifies_client_fault_non_retryable_blocks_headers() -> None:
    client_fault_xml = (
        b'<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/">'
        b"<soapenv:Body><soapenv:Fault><faultcode>soap:Client</faultcode>"
        b"<faultstring>Invalid meter ID</faultstring></soapenv:Fault>"
        b"</soapenv:Body></soapenv:Envelope>"
    )
    server_fault_xml = (
        b'<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/">'
        b"<soapenv:Body><soapenv:Fault><faultcode>soap:Server</faultcode>"
        b"<faultstring>Temporary overload</faultstring></soapenv:Fault>"
        b"</soapenv:Body></soapenv:Envelope>"
    )

    def _handler(req: httpx.Request) -> httpx.Response:
        if "client-fault" in str(req.url):
            return httpx.Response(500, content=client_fault_xml)
        if "server-fault" in str(req.url):
            return httpx.Response(500, content=server_fault_xml)
        if "502" in str(req.url):
            return httpx.Response(502, content=b"<html>502 Bad Gateway</html>")
        return httpx.Response(302, headers={"Location": "https://other.example/soap"})

    async with ResilientHttpClient(
        resolver=_StaticResolver(),
        retry_policy=HttpRetryPolicy(max_retries=0),
        transport=httpx.MockTransport(_handler),
    ) as http_client:
        soap = SoapMtlsClient(http_client, soap_version=SoapVersion.SOAP_1_1)
        assert soap.soap_version is SoapVersion.SOAP_1_1

        # SOAP 1.1 Client fault is NON-retryable even on HTTP 500 (M8)
        cf = (
            await soap.invoke_detailed(
                endpoint_url="https://client-fault.utility.example/soap",
                service_namespace="http://ns.example",
                operation_name="Ping",
            )
        ).unwrap_err()
        assert cf.error.code == "SOAP_FAULT"
        assert cf.is_retryable is False

        # SOAP 1.1 Server fault on HTTP 500 IS retryable
        sf = (
            await soap.invoke_detailed(
                endpoint_url="https://server-fault.utility.example/soap",
                service_namespace="http://ns.example",
                operation_name="Ping",
            )
        ).unwrap_err()
        assert sf.error.code == "SOAP_FAULT"
        assert sf.is_retryable is True

        # Non-XML 502 HTML gateway error surfaces as retryable SOAP_HTTP_ERROR
        gw = (
            await soap.invoke_detailed(
                endpoint_url="https://502.utility.example/soap",
                service_namespace="http://ns.example",
                operation_name="Ping",
            )
        ).unwrap_err()
        assert gw.error.code == "SOAP_HTTP_ERROR"
        assert gw.is_retryable is True

        # Reserved header override (SOAPAction / Authorization) rejected (M8)
        hdr_fail = (
            await soap.invoke_detailed(
                endpoint_url="https://other.utility.example/soap",
                service_namespace="http://ns.example",
                operation_name="Ping",
                extra_headers={"SOAPAction": '"evil"'},
            )
        ).unwrap_err()
        assert hdr_fail.error.code == "RESERVED_HEADER_OVERRIDE_BLOCKED"

        # Invalid SOAPAction and 302 redirect rejected
        assert (
            await soap.invoke_detailed(
                endpoint_url="https://other.utility.example/soap",
                service_namespace="http://ns.example",
                operation_name="Ping",
                soap_action='bad"\r\naction',
            )
        ).unwrap_err().error.code == "INVALID_SOAP_ACTION"
        assert (
            await soap.invoke_detailed(
                endpoint_url="https://other.utility.example/soap",
                service_namespace="http://ns.example",
                operation_name="Ping",
            )
        ).unwrap_err().error.code == "SOAP_REDIRECT_BLOCKED"


# ---------------------------------------------------------------------------
# Claim-Check & SFTP Transport Tests
# ---------------------------------------------------------------------------


@pytest.mark.unit
async def test_claim_check_router_spills_streams_blocks_layer_escape() -> None:
    storage = ObstoreObjectStorage.in_memory()
    router = ClaimCheckRouter(storage, threshold_bytes=64, max_resolve_bytes=1024)

    small_env = (await router.route(stream_name="mdm", payload_bytes=b'{"ok":true}')).unwrap()
    assert small_env.mode is ClaimCheckMode.INLINE
    assert (await router.resolve_payload(small_env)).unwrap() == b'{"ok":true}'

    large_payload = b'{"meter":"MTR-1","kwh":1.5}\n' * 20
    large_env = (
        await router.route(stream_name="mdm", payload_bytes=large_payload, batch_id="ig_bat_cc1")
    ).unwrap()
    assert large_env.mode is ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK
    assert large_env.claim_check_uri is not None
    assert f"{StorageLayer.CLAIM_CHECK.value}/" in large_env.claim_check_uri
    assert f"{StorageLayer.SILVER.value}/" not in large_env.claim_check_uri
    assert (await router.resolve_payload(large_env)).unwrap() == large_payload

    # Uppercase SHA-256 normalized to lowercase on ClaimCheckEnvelope (M9)
    upper_env = ClaimCheckEnvelope(
        mode=ClaimCheckMode.INLINE,
        payload_sha256=hashlib.sha256(b"hi").hexdigest().upper(),
        payload_bytes_length=2,
        inline_bytes=b"hi",
    )
    assert upper_env.payload_sha256 == hashlib.sha256(b"hi").hexdigest()
    assert (await router.resolve_payload(upper_env)).unwrap() == b"hi"

    # Cross-layer escapes rejected strictly (C8)
    for bad_uri in (
        "silver/mdm/2026-11-01/b.json",
        "memory://integrena-cell/audit/claim-check/2026-11-01/b.json",
        "memory://integrena-cell/claim-check/../audit/secret.json",
        "memory://integrena-cell/claim-check/mdm/2026-11-01/b.json?sig=1",
    ):
        bad_env = ClaimCheckEnvelope(
            mode=ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK,
            payload_sha256="a" * 64,
            payload_bytes_length=10,
            claim_check_uri=bad_uri,
        )
        assert (
            await router.resolve_payload(bad_env)
        ).unwrap_err().code == "INVALID_CLAIM_CHECK_URI"

    # Oversized envelope rejected before storage I/O (M9)
    oversized_env = ClaimCheckEnvelope(
        mode=ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK,
        payload_sha256="a" * 64,
        payload_bytes_length=2048,
        claim_check_uri=large_env.claim_check_uri,
    )
    assert (
        await router.resolve_payload(oversized_env)
    ).unwrap_err().code == "DECOMPRESSION_LIMIT_EXCEEDED"

    # Declared size mismatch rejected
    bad_size_env = ClaimCheckEnvelope(
        mode=ClaimCheckMode.INLINE,
        payload_sha256=hashlib.sha256(b"hello").hexdigest(),
        payload_bytes_length=999,
        inline_bytes=b"hello",
    )
    assert (
        await router.resolve_payload(bad_size_env)
    ).unwrap_err().code == "CLAIM_CHECK_SIZE_MISMATCH"


# ---------------------------------------------------------------------------
# Two-Phase Delivery Ledger Executor Tests
# ---------------------------------------------------------------------------


@pytest.mark.unit
async def test_two_phase_executor_persists_retrying_reclaims_replays_idempotently() -> None:
    repo = _InMemoryDeliveryLedgerRepo()
    commits = 0

    async def _commit() -> None:
        nonlocal commits
        commits += 1

    executor = TwoPhaseDeliveryExecutor(repo, commit_fn=_commit)

    async def _send_503() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        return Result.fail(
            DeliveryTransportFailure(
                error=TransientError(
                    code="SAP_ISU_HTTP_ERROR",
                    message="503 busy Bearer topsecret123456",
                    remediation_hint="retry",
                ),
                http_status_code=503,
                response_payload_json={"detail": "down", "access_token": "secret-tok"},
                is_retryable=True,
                retry_after_seconds=10.0,
            )
        )

    req = DeliveryExecutionRequest(
        idempotency_key="sap:so:503",
        target_system="SAP_ISU",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="ig_sro_503",
        record_count=1,
        payload_bytes=b'{"order":"SO-503"}',
        request_payload_json={"order": "SO-503", "client_secret": "hide-me"},
    )
    assert (await executor.execute(req, _send_503)).is_err
    assert commits == 2

    persisted = await repo.get_by_idempotency_key("sap:so:503")
    assert persisted is not None
    assert persisted.target_system == "sap_isu"
    assert persisted.status is DeliveryStatus.RETRYING
    assert persisted.http_status_code == 503
    assert persisted.error_detail is not None
    assert "topsecret123456" not in persisted.error_detail
    assert persisted.response_payload_json == {"detail": "down", "access_token": REDACTED_VALUE}
    assert persisted.request_payload_json == {"order": "SO-503", "client_secret": REDACTED_VALUE}

    async def _send_ok() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        return Result.ok(
            DeliveryTransportOutcome(
                http_status_code=201,
                external_ack_id="SAP-ACK-503",
                response_payload_json={"id": "SAP-ACK-503"},
            )
        )

    ok_receipt = (await executor.execute(req, _send_ok)).unwrap()
    assert ok_receipt.external_ack_id == "SAP-ACK-503"
    assert ok_receipt.delivered_at_utc is not None

    replay_receipt = (await executor.execute(req, _send_ok)).unwrap()
    assert replay_receipt.was_idempotent_replay is True
    assert replay_receipt.delivered_at_utc == ok_receipt.delivered_at_utc


@pytest.mark.unit
async def test_two_phase_executor_spills_post_claim_with_authoritative_id_scrubs_raw_xml() -> None:
    storage = ObstoreObjectStorage.in_memory()
    repo = _InMemoryDeliveryLedgerRepo()
    executor = TwoPhaseDeliveryExecutor(repo, audit_storage=storage, inline_max_bytes=64)

    # First attempt fails transiently after spilling; second attempt reclaims and keeps same URI (B6)
    big_req_payload: JsonDict = {"data": "x" * 120, "api_key": "secret-key"}
    big_req_bytes = json.dumps(big_req_payload).encode("utf-8")
    req = DeliveryExecutionRequest(
        idempotency_key="big:spill:1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.BATCH,
        source_ref_id="ig_bat_big",
        record_count=10,
        payload_bytes=big_req_bytes,
        request_payload_json=big_req_payload,
        payload_extension="xml",  # C10: JSON spill MUST use .json extension even if caller passed xml
    )

    async def _send_fail() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        return Result.fail(
            DeliveryTransportFailure(
                error=TransientError(code="ERR", message="retry", remediation_hint="retry"),
                is_retryable=True,
            )
        )

    async def _send_big_response() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        return Result.ok(
            DeliveryTransportOutcome(
                http_status_code=200,
                external_ack_id="ACK-BIG",
                response_payload_json={"items": "y" * 200, "token": "hide-me"},
            )
        )

    assert (await executor.execute(req, _send_fail)).is_err
    first_row = await repo.get_by_idempotency_key("big:spill:1")
    assert first_row is not None
    assert first_row.outbound_payload_uri is not None
    assert first_row.id in first_row.outbound_payload_uri
    assert ".json.zst" in first_row.outbound_payload_uri

    receipt = (await executor.execute(req, _send_big_response)).unwrap()
    assert receipt.outbound_payload_uri == first_row.outbound_payload_uri
    persisted = await repo.get_by_idempotency_key("big:spill:1")
    assert persisted is not None
    assert persisted.response_payload_json is not None
    assert persisted.response_payload_json.get("_response_spilled") is True

    # Raw XML bytes without request_payload_json MUST be scrubbed before spilling (C10)
    raw_xml = (
        b"<Envelope><Password>raw-xml-secret-99</Password><Data>"
        + (b"Z" * 100)
        + b"</Data></Envelope>"
    )
    raw_req = DeliveryExecutionRequest(
        idempotency_key="raw:xml:spill",
        target_system="itron",
        transport=DeliveryTransport.SOAP,
        source_ref_type=DeliverySourceRefType.BATCH,
        source_ref_id="ig_bat_xml",
        record_count=1,
        payload_bytes=raw_xml,
        request_payload_json=None,
        payload_extension="xml",
    )
    xml_receipt = (await executor.execute(raw_req, _send_big_response)).unwrap()
    assert xml_receipt.outbound_payload_uri is not None
    stored_xml = (await storage.get_bytes(xml_receipt.outbound_payload_uri)).unwrap()
    assert b"raw-xml-secret-99" not in stored_xml


@pytest.mark.unit
async def test_two_phase_executor_keeps_inflight_on_mid_send_cancel_exception() -> None:
    repo = _InMemoryDeliveryLedgerRepo()
    executor = TwoPhaseDeliveryExecutor(repo)

    async def _raise_boom() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        raise RuntimeError("boom")

    async def _raise_cancel() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        raise asyncio.CancelledError

    crash_req = DeliveryExecutionRequest(
        idempotency_key="big:crash:1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="ig_sro_crash",
        record_count=1,
        payload_bytes=b"{}",
        request_payload_json={},
    )
    with pytest.raises(RuntimeError, match="boom"):
        await executor.execute(crash_req, _raise_boom)
    crashed = await repo.get_by_idempotency_key("big:crash:1")
    assert crashed is not None
    # B7: Uncertain external outcome stays IN_FLIGHT for lease-expiry reconciliation
    assert crashed.status is DeliveryStatus.IN_FLIGHT

    cancel_req = DeliveryExecutionRequest(
        idempotency_key="big:cancel:1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="ig_sro_cancel",
        record_count=1,
        payload_bytes=b"{}",
        request_payload_json={},
    )
    with pytest.raises(asyncio.CancelledError):
        await executor.execute(cancel_req, _raise_cancel)
    cancelled = await repo.get_by_idempotency_key("big:cancel:1")
    assert cancelled is not None
    assert cancelled.status is DeliveryStatus.IN_FLIGHT


@pytest.mark.unit
async def test_two_phase_executor_blocks_active_stale_inflight_rows() -> None:
    repo = _InMemoryDeliveryLedgerRepo()
    executor = TwoPhaseDeliveryExecutor(repo)

    async def _send_ok() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
        return Result.ok(DeliveryTransportOutcome(http_status_code=200, external_ack_id="OK"))

    stale_entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="sap:stale:1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="ig_sro_stale",
        payload_sha256=hashlib.sha256(b"{}").hexdigest(),
        record_count=1,
        created_at_utc=datetime.now(UTC) - timedelta(hours=1),
        lease_seconds=60,
        request_payload_json={},
    ).unwrap()
    repo.by_key[stale_entry.idempotency_key] = stale_entry
    assert (
        await executor.execute(
            DeliveryExecutionRequest(
                idempotency_key="sap:stale:1",
                target_system="sap_isu",
                transport=DeliveryTransport.REST,
                source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
                source_ref_id="ig_sro_stale",
                record_count=1,
                payload_bytes=b"{}",
                request_payload_json={},
            ),
            _send_ok,
        )
    ).unwrap_err().code == "DELIVERY_STALE_IN_FLIGHT_RECONCILIATION_REQUIRED"

    active_entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="sap:active:1",
        target_system="sap_isu",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
        source_ref_id="ig_sro_active",
        payload_sha256=hashlib.sha256(b"{}").hexdigest(),
        record_count=1,
        created_at_utc=datetime.now(UTC),
        lease_seconds=300,
        request_payload_json={},
    ).unwrap()
    repo.by_key[active_entry.idempotency_key] = active_entry
    assert (
        await executor.execute(
            DeliveryExecutionRequest(
                idempotency_key="sap:active:1",
                target_system="sap_isu",
                transport=DeliveryTransport.REST,
                source_ref_type=DeliverySourceRefType.SERVICE_ORDER,
                source_ref_id="ig_sro_active",
                record_count=1,
                payload_bytes=b"{}",
                request_payload_json={},
            ),
            _send_ok,
        )
    ).unwrap_err().code == "DELIVERY_ALREADY_IN_FLIGHT"


# ---------------------------------------------------------------------------
# Outbound HES Connectors & Registry Tests
# ---------------------------------------------------------------------------


@pytest.mark.unit
async def test_hes_registry_validates_duplicates_unknown_vendors() -> None:
    repo = _InMemoryDeliveryLedgerRepo()
    executor = TwoPhaseDeliveryExecutor(repo)
    async with ResilientHttpClient(
        resolver=_StaticResolver(),
        transport=httpx.MockTransport(lambda req: httpx.Response(202, json={"requestId": "A"})),
    ) as http_client:
        c1 = LandisGyrHesConnector(
            base_url="https://landis.utility.example",
            http_client=http_client,
            delivery_executor=executor,
        )
        c2 = LandisGyrHesConnector(
            base_url="https://landis2.utility.example",
            http_client=http_client,
            delivery_executor=executor,
        )
        with pytest.raises(ValueError, match="already registered"):
            HesConnectorRegistry((c1, c2))

        registry = HesConnectorRegistry((c1,))
        assert registry.resolve(HesVendor.LANDIS_GYR).unwrap() is c1
        assert registry.resolve("LANDIS_GYR").unwrap() is c1
        assert registry.resolve("   ").unwrap_err().code == "UNSUPPORTED_HES_VENDOR"
        assert registry.resolve("unknown_vendor").unwrap_err().code == "UNSUPPORTED_HES_VENDOR"
        assert registry.resolve(HesVendor.ZONOS).unwrap_err().code == "UNSUPPORTED_HES_VENDOR"


@pytest.mark.unit
async def test_hes_connectors_dispatch_all_five_reject_redirects_multispeak_errors() -> None:
    seen_headers: list[dict[str, str]] = []

    def _hes_handler(request: httpx.Request) -> httpx.Response:
        seen_headers.append(dict(request.headers))
        if "redirect" in str(request.url):
            return httpx.Response(302, headers={"Location": "https://evil.example/steal"})
        if "ms-err" in str(request.url):
            return httpx.Response(
                200,
                content=(
                    b'<soapenv:Envelope xmlns:soapenv="http://www.w3.org/2003/05/soap-envelope">'
                    b"<soapenv:Body><InitiateMeterReadByMeterIDsResponse>"
                    b'<errorObject errorString="Unknown meter MTR-BAD"/>'
                    b"</InitiateMeterReadByMeterIDsResponse></soapenv:Body></soapenv:Envelope>"
                ),
            )
        if "soap" in str(request.url):
            return httpx.Response(
                200,
                content=(
                    b'<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/">'
                    b"<soapenv:Body><Response><transactionID>ITRON-TX-88</transactionID></Response>"
                    b"</soapenv:Body></soapenv:Envelope>"
                ),
            )
        return httpx.Response(202, json={"requestId": f"ACK-{request.url.path}"})

    repo = _InMemoryDeliveryLedgerRepo()
    executor = TwoPhaseDeliveryExecutor(repo)
    async with ResilientHttpClient(
        resolver=_StaticResolver(),
        transport=httpx.MockTransport(_hes_handler),
    ) as http_client:
        redir_conn = LandisGyrHesConnector(
            base_url="https://redirect.utility.example",
            http_client=http_client,
            delivery_executor=executor,
        )
        assert (
            await redir_conn.dispatch_interval_extract(
                HesSliceDispatchSpec(
                    slice_id="ig_slc_redir",
                    job_id="ig_job_1",
                    correlation_id="corr-r",
                    hes_vendor=HesVendor.LANDIS_GYR,
                    hes_endpoint_key="lg_main",
                    meter_serials=("MTR-1",),
                    range_start_utc=_utc(0),
                    range_end_utc=_utc(1),
                )
            )
        ).unwrap_err().code == "HES_LANDIS_GYR_REDIRECT_BLOCKED"

        err_itron = ItronOpenWayHesConnector(
            endpoint_url="https://ms-err.utility.example/soap",
            soap_client=SoapMtlsClient(http_client),
            delivery_executor=executor,
        )
        assert (
            await err_itron.dispatch_interval_extract(
                HesSliceDispatchSpec(
                    slice_id="ig_slc_mserr",
                    job_id="ig_job_1",
                    correlation_id="corr-e",
                    hes_vendor=HesVendor.ITRON,
                    hes_endpoint_key="itron_main",
                    meter_serials=("MTR-BAD",),
                    range_start_utc=_utc(0),
                    range_end_utc=_utc(1),
                )
            )
        ).unwrap_err().code == "HES_ITRON_MULTISPEAK_ERROR"

        registry = HesConnectorRegistry(
            (
                LandisGyrHesConnector(
                    base_url="https://landis.utility.example",
                    http_client=http_client,
                    delivery_executor=executor,
                ),
                ItronOpenWayHesConnector(
                    endpoint_url="https://itron.utility.example/soap",
                    soap_client=SoapMtlsClient(http_client, soap_version=SoapVersion.SOAP_1_1),
                    delivery_executor=executor,
                ),
                ZonosHesConnector(
                    base_url="https://zonos.utility.example",
                    http_client=http_client,
                    delivery_executor=executor,
                ),
                SiemensEnergyIpHesConnector(
                    base_url="https://siemens.utility.example",
                    http_client=http_client,
                    delivery_executor=executor,
                ),
                SensusFlexNetHesConnector(
                    base_url="https://sensus.utility.example",
                    http_client=http_client,
                    delivery_executor=executor,
                ),
            )
        )
        assert len(registry.registered_vendors) == 5
        for vendor in (
            HesVendor.LANDIS_GYR,
            HesVendor.ITRON,
            HesVendor.ZONOS,
            HesVendor.SIEMENS,
            HesVendor.SENSUS,
        ):
            conn = registry.resolve(vendor).unwrap()
            ack = (
                await conn.dispatch_interval_extract(
                    HesSliceDispatchSpec(
                        slice_id=f"ig_slc_{vendor.value}",
                        job_id="ig_job_1",
                        correlation_id="corr-1",
                        hes_vendor=vendor,
                        hes_endpoint_key=f"{vendor.value}_main",
                        meter_serials=("MTR-1", "MTR-2"),
                        range_start_utc=_utc(0),
                        range_end_utc=_utc(2),
                        callback_url="https://cell.utility.example/cb",
                        idempotency_key="   ",  # Blank falls back to canonical vendor_key (m7)
                    )
                )
            ).unwrap()
            assert ack.vendor_key == vendor.value
            ledger_row = await repo.get_by_idempotency_key(
                f"hes:{vendor.value}:ig_slc_{vendor.value}"
            )
            assert ledger_row is not None
            if vendor is HesVendor.ITRON:
                assert ack.external_request_id == "ITRON-TX-88"

            cmd_ack = (
                await conn.send_device_command(
                    DeviceControlCommand(
                        command_id=f"ig_cmd_{vendor.value}",
                        correlation_id="corr-cmd",
                        hes_vendor=vendor,
                        hes_endpoint_key=f"{vendor.value}_main",
                        meter_serial="MTR-1",
                        hes_device_id="DEV-1",
                        command_type=DeviceCommandType.REMOTE_DISCONNECT,
                        requested_at_utc=_utc(3),
                        reason="move-out",
                    )
                )
            ).unwrap()
            assert cmd_ack.vendor_key == vendor.value

        # Verify Itron SOAP forwarded Idempotency-Key & X-Correlation-Id headers (M14)
        assert any(
            h.get("idempotency-key") == "hes:itron:ig_slc_itron"
            and h.get("x-correlation-id") == "corr-1"
            for h in seen_headers
        )


# ---------------------------------------------------------------------------
# Enterprise Connectors (Oracle MDM, SAP IS-U, Itron EE, OMS) Tests
# ---------------------------------------------------------------------------


@pytest.mark.unit
async def test_oracle_mdm_omits_silver_uri_uses_claim_check_base64_roundtrips() -> None:
    captured_bodies: list[dict[str, object]] = []

    def _mdm_handler(req: httpx.Request) -> httpx.Response:
        captured_bodies.append(json.loads(req.content.decode("utf-8")))
        return httpx.Response(200, json={"ackId": "MDM-ACK-1"})

    storage = ObstoreObjectStorage.in_memory()
    repo = _InMemoryDeliveryLedgerRepo()
    executor = TwoPhaseDeliveryExecutor(repo, audit_storage=storage)
    claim_check = ClaimCheckRouter(storage, threshold_bytes=64)

    async with ResilientHttpClient(
        resolver=_StaticResolver(),
        transport=httpx.MockTransport(_mdm_handler),
    ) as http_client:
        mdm = OracleMdmEgressAdapter(
            endpoint_url="https://mdm.utility.example/api/batches",
            http_client=http_client,
            claim_check_router=claim_check,
            delivery_executor=executor,
        )

        # Digest mismatch rejected before Phase 1 claim
        big_batch = json.dumps({"rows": list(range(10))}).encode("utf-8") * 4
        big_sha = hashlib.sha256(big_batch).hexdigest()
        assert (
            await mdm.deliver_silver_batch(
                payload_bytes=big_batch,
                idempotency_key="mdm:badsha",
                metadata=BatchDeliveryMetadata(
                    batch_id="ig_bat_bad",
                    hes_vendor=HesVendor.ZONOS.value,
                    record_count=40,
                    payload_sha256="0" * 64,
                ),
            )
        ).unwrap_err().code == "BATCH_PAYLOAD_DIGEST_MISMATCH"

        # Claim-Check delivery omits internal silverUri from outbound wire body (m6) & writes claim-check/
        receipt = (
            await mdm.deliver_silver_batch(
                payload_bytes=big_batch,
                idempotency_key="mdm:bat:1",
                metadata=BatchDeliveryMetadata(
                    batch_id="ig_bat_1",
                    hes_vendor=HesVendor.ZONOS.value,
                    record_count=40,
                    payload_sha256=big_sha,
                    correlation_id="corr-mdm",
                    silver_uri="memory://integrena-cell/silver/internal/secret.parquet",
                ),
            )
        ).unwrap()
        assert receipt.transport is DeliveryTransport.OBJECT_CLAIM_CHECK
        assert receipt.outbound_payload_uri is not None
        assert "claim-check/" in receipt.outbound_payload_uri
        assert "silverUri" not in captured_bodies[0]
        assert captured_bodies[0]["deliveryMode"] == ClaimCheckMode.OBJECT_STORAGE_CLAIM_CHECK.value

        # Non-UTF-8 binary inline batch encodes cleanly as Base64 and round-trips identically (M15)
        binary_payload = b"\xff\xfe\x00\x01binary-parquet-snippet"
        bin_receipt = (
            await mdm.deliver_silver_batch(
                payload_bytes=binary_payload,
                idempotency_key="mdm:bin:1",
                metadata=BatchDeliveryMetadata(
                    batch_id="ig_bat_bin",
                    hes_vendor=HesVendor.ZONOS.value,
                    record_count=1,
                    payload_sha256=hashlib.sha256(binary_payload).hexdigest(),
                ),
            )
        ).unwrap()
        assert bin_receipt.transport is DeliveryTransport.REST
        assert captured_bodies[1]["payloadEncoding"] == "base64"
        encoded_str = captured_bodies[1]["payloadText"]
        assert isinstance(encoded_str, str)
        assert base64.b64decode(encoded_str) == binary_payload


@pytest.mark.unit
async def test_sap_isu_handles_patch_request_id_odata_header_missing_id_reconciliation() -> None:
    sap_requests: list[tuple[str, str, dict[str, object]]] = []

    def _sap_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        body = json.loads(request.content.decode("utf-8"))
        sap_requests.append((request.method, url, body))
        if "no-id" in url:
            return httpx.Response(204)
        if "entity-header" in url:
            return httpx.Response(
                204,
                headers={
                    "OData-EntityId": (
                        "https://sap.utility.example/sap/opu/odata/sap/ISU_DEVICE_SRV/"
                        "Devices('EQ''900')"
                    )
                },
            )
        if request.method == "POST":
            return httpx.Response(201, json={"d": {"OrderId": "SAP'DOC-1"}})
        # PATCH returning 200 OK with transient requestId MUST NOT corrupt GEM external_id (C11)
        return httpx.Response(200, json={"requestId": "TRANSIENT-REQ-999"})

    repo = _InMemoryDeliveryLedgerRepo()
    gem_repo = _InMemoryGemRepo()
    executor = TwoPhaseDeliveryExecutor(repo)
    await gem_repo.upsert(
        GlobalEntityMapEntry.create(
            entity_type=GemEntityType.SERVICE_POINT,
            canonical_id="SP-1",
            external_system="sap_isu",
            external_id="SAP-INST-AUTO-99",
            now_utc=_utc(0),
        ).unwrap()
    )

    async with ResilientHttpClient(
        resolver=_StaticResolver(),
        transport=httpx.MockTransport(_sap_handler),
    ) as http_client:
        sap = SapIsuErpConnector(
            base_url="https://sap.utility.example",
            http_client=http_client,
            delivery_executor=executor,
            gem_repo=gem_repo,
        )
        so = ServiceOrder.create(
            external_order_id="CIS-SO-1",
            service_point_id="SP-1",
            order_type=ServiceOrderType.MOVE_IN,
            requested_at_utc=_utc(1),
            meter_serial="MTR-1",
        ).unwrap()

        sync1 = (await sap.sync_service_order(so, idempotency_key="sap:so:1")).unwrap()
        assert sync1.external_entity_id == "SAP'DOC-1"
        assert sap_requests[0][0] == "POST"
        assert sap_requests[0][2]["InstallationId"] == "SAP-INST-AUTO-99"

        # Unchanged payload skipped without network call
        sync2 = (await sap.sync_service_order(so, idempotency_key="sap:so:noop")).unwrap()
        assert sync2.skipped_unchanged is True
        assert sync2.delivery_receipt is None

        # PATCH escapes single quote as '' before URL encoding & preserves SAP'DOC-1 in GEM (C11, M14)
        so_val = so.mark_validated(updated_at_utc=_utc(2)).unwrap()
        sync3 = (await sap.sync_service_order(so_val, idempotency_key="sap:so:patch")).unwrap()
        assert sync3.external_entity_id == "SAP'DOC-1"
        assert sap_requests[1][0] == "PATCH"
        assert "('SAP%27%27DOC-1')" in sap_requests[1][1]

        # POST returning 204 + OData-EntityId extracts real SAP key cleanly (C11)
        sap_hdr = SapIsuErpConnector(
            base_url="https://entity-header.sap.utility.example",
            http_client=http_client,
            delivery_executor=executor,
            gem_repo=gem_repo,
        )
        asset = MeterAsset.create(
            meter_serial="MTR-SAP-1",
            iana_timezone="UTC",
            effective_from_utc=_utc(1),
            multiplier=Decimal("1"),
        ).unwrap()
        asset_sync = (await sap_hdr.sync_meter_asset(asset, idempotency_key="sap:mtr:hdr")).unwrap()
        assert asset_sync.external_entity_id == "EQ'900"

        # POST returning 204 with NO body and NO header fails with GEM_SYNC_RECONCILIATION_REQUIRED (C11)
        sap_no_id = SapIsuErpConnector(
            base_url="https://no-id.sap.utility.example",
            http_client=http_client,
            delivery_executor=executor,
            gem_repo=gem_repo,
        )
        wo = WorkOrder.create(
            external_work_order_id="MAX-WO-NOID",
            service_point_id="SP-1",
            work_type="METER_VERIFY",
            created_at_utc=_utc(1),
        ).unwrap()
        no_id_err = (
            await sap_no_id.sync_work_order(wo, idempotency_key="sap:wo:noid")
        ).unwrap_err()
        assert no_id_err.code == "GEM_SYNC_RECONCILIATION_REQUIRED"
        assert (
            await gem_repo.resolve_external_id(
                entity_type=GemEntityType.WORK_ORDER,
                canonical_id=wo.id,
                external_system="sap_isu",
            )
            is None
        )

        # Post-delivery GEM upsert failure surfaces GEM_SYNC_RECONCILIATION_REQUIRED
        sap_fail_gem = SapIsuErpConnector(
            base_url="https://sap.utility.example",
            http_client=http_client,
            delivery_executor=executor,
            gem_repo=_InMemoryGemRepo(fail_upsert=True),
        )
        wo2 = WorkOrder.create(
            external_work_order_id="MAX-WO-SPLIT",
            service_point_id="SP-1",
            work_type="METER_VERIFY",
            created_at_utc=_utc(1),
        ).unwrap()
        assert (
            await sap_fail_gem.sync_work_order(wo2, idempotency_key="sap:wo:split")
        ).unwrap_err().code == "GEM_SYNC_RECONCILIATION_REQUIRED"


@pytest.mark.unit
async def test_itron_ee_handles_xml_control_chars_headers_claim_check_vendor_errors() -> None:
    captured_requests: list[tuple[dict[str, str], bytes]] = []

    def _iee_handler(request: httpx.Request) -> httpx.Response:
        captured_requests.append((dict(request.headers), request.content))
        if "iee-err" in str(request.url):
            return httpx.Response(
                200,
                content=(
                    b'<soapenv:Envelope xmlns:soapenv="http://www.w3.org/2003/05/soap-envelope">'
                    b"<soapenv:Body><ImportResponse Status='Failed'><Error>Bad XML</Error>"
                    b"</ImportResponse></soapenv:Body></soapenv:Envelope>"
                ),
            )
        return httpx.Response(
            200,
            content=(
                b'<soapenv:Envelope xmlns:soapenv="http://www.w3.org/2003/05/soap-envelope">'
                b"<soapenv:Body><ImportResponse><ImportJobId>IEE-JOB-77</ImportJobId>"
                b"</ImportResponse></soapenv:Body></soapenv:Envelope>"
            ),
        )

    assert encode_inline_xml_safe_or_base64(b"abc\x00def")[1] == "base64"

    storage = ObstoreObjectStorage.in_memory()
    repo = _InMemoryDeliveryLedgerRepo()
    executor = TwoPhaseDeliveryExecutor(repo, audit_storage=storage)
    claim_check = ClaimCheckRouter(storage, threshold_bytes=64)

    async with ResilientHttpClient(
        resolver=_StaticResolver(),
        transport=httpx.MockTransport(_iee_handler),
    ) as http_client:
        iee = ItronEeMdmEgressAdapter(
            endpoint_url="https://iee.utility.example/soap",
            soap_client=SoapMtlsClient(http_client),
            claim_check_router=claim_check,
            delivery_executor=executor,
        )

        # Reserved SOAPAction override in metadata.extra_headers blocked upfront (C12)
        ctrl_payload = b"<Reads>\x00</Reads>"
        ctrl_sha = hashlib.sha256(ctrl_payload).hexdigest()
        assert (
            await iee.deliver_silver_batch(
                payload_bytes=ctrl_payload,
                idempotency_key="iee:badhdr",
                metadata=BatchDeliveryMetadata(
                    batch_id="ig_bat_hdr",
                    hes_vendor=HesVendor.ITRON.value,
                    record_count=1,
                    payload_sha256=ctrl_sha,
                    extra_headers=(("SOAPAction", '"hacked"'),),
                ),
            )
        ).unwrap_err().code == "RESERVED_HEADER_OVERRIDE_BLOCKED"

        # Inline XML control chars Base64-encoded + headers forwarded (C12)
        receipt = (
            await iee.deliver_silver_batch(
                payload_bytes=ctrl_payload,
                idempotency_key="iee:bat:ctrl",
                metadata=BatchDeliveryMetadata(
                    batch_id="ig_bat_ctrl",
                    hes_vendor=HesVendor.ITRON.value,
                    record_count=1,
                    payload_sha256=ctrl_sha,
                    correlation_id="corr-iee",
                    extra_headers=(("X-Utility-Cell", "cell-west"),),
                ),
            )
        ).unwrap()
        assert receipt.external_ack_id == "IEE-JOB-77"
        assert receipt.target_system == TargetSystem.ITRON_EE.value
        hdrs0, body0 = captured_requests[0]
        assert hdrs0["idempotency-key"] == "iee:bat:ctrl"
        assert hdrs0["x-correlation-id"] == "corr-iee"
        assert hdrs0["x-utility-cell"] == "cell-west"
        assert b"<ns:PayloadEncoding>base64</ns:PayloadEncoding>" in body0

        # Large batch spills via Claim-Check mode (M15)
        big_xml = b"<Reads>" + (b"<R v='1'/>" * 20) + b"</Reads>"
        cc_receipt = (
            await iee.deliver_silver_batch(
                payload_bytes=big_xml,
                idempotency_key="iee:bat:cc",
                metadata=BatchDeliveryMetadata(
                    batch_id="ig_bat_cc",
                    hes_vendor=HesVendor.ITRON.value,
                    record_count=20,
                    payload_sha256=hashlib.sha256(big_xml).hexdigest(),
                ),
            )
        ).unwrap()
        assert cc_receipt.transport is DeliveryTransport.OBJECT_CLAIM_CHECK
        assert cc_receipt.outbound_payload_uri is not None
        assert "claim-check/" in cc_receipt.outbound_payload_uri

        # HTTP 200 Status='Failed' <Error> rejected
        iee_err = ItronEeMdmEgressAdapter(
            endpoint_url="https://iee-err.utility.example/soap",
            soap_client=SoapMtlsClient(http_client),
            claim_check_router=claim_check,
            delivery_executor=executor,
        )
        assert (
            await iee_err.deliver_silver_batch(
                payload_bytes=b"<Reads/>",
                idempotency_key="iee:bat:err",
                metadata=BatchDeliveryMetadata(
                    batch_id="ig_bat_err",
                    hes_vendor=HesVendor.ITRON.value,
                    record_count=1,
                    payload_sha256=hashlib.sha256(b"<Reads/>").hexdigest(),
                ),
            )
        ).unwrap_err().code == "ITRON_EE_SOAP_ERROR"


@pytest.mark.unit
async def test_oms_publisher_handles_empty_single_cluster_digest_http_errors() -> None:
    def _oms_handler(request: httpx.Request) -> httpx.Response:
        if "err" in str(request.url):
            return httpx.Response(503, json={"error": "oms unavailable"})
        return httpx.Response(200, json={"ackId": "OMS-ACK-1"})

    repo = _InMemoryDeliveryLedgerRepo()
    executor = TwoPhaseDeliveryExecutor(repo)
    o1 = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="ext-o1",
            meter_serial="MTR-1",
            hes_vendor=HesVendor.LANDIS_GYR.value,
            detected_at_utc=_utc(4),
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            feeder_id="FDR-01",
        )
    ).unwrap()
    o2 = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="ext-o2",
            meter_serial="MTR-2",
            hes_vendor=HesVendor.LANDIS_GYR.value,
            detected_at_utc=_utc(4),
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            feeder_id="FDR-01",
        )
    ).unwrap()
    o3 = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="ext-o3",
            meter_serial="MTR-3",
            hes_vendor=HesVendor.LANDIS_GYR.value,
            detected_at_utc=_utc(4),
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.FEEDER,
            feeder_id="FDR-01",
        )
    ).unwrap()

    async with ResilientHttpClient(
        resolver=_StaticResolver(),
        retry_policy=HttpRetryPolicy(max_retries=0),
        transport=httpx.MockTransport(_oms_handler),
    ) as http_client:
        oms = OmsHttpPublisher(
            endpoint_url="https://oms.utility.example/api/outages",
            http_client=http_client,
            delivery_executor=executor,
        )
        # Empty tuple rejected
        assert (
            await oms.publish_outages((), idempotency_key="oms:empty")
        ).unwrap_err().code == "EMPTY_OUTAGE_BATCH"

        # Single event uses DeliverySourceRefType.METER_EVENT
        single_receipt = (await oms.publish_outages((o1,), idempotency_key="oms:single:1")).unwrap()
        assert single_receipt.published_count == 1
        assert (
            len(
                await repo.list_by_source_ref(
                    source_ref_type=DeliverySourceRefType.METER_EVENT, source_ref_id=o1.id
                )
            )
            == 1
        )

        # Distinct fallback clusters of same size on same feeder get distinct member-digest IDs (M14)
        await oms.publish_outages((o1, o2), idempotency_key="oms:c1")
        await oms.publish_outages((o1, o3), idempotency_key="oms:c2")
        r1 = await repo.get_by_idempotency_key("oms:c1")
        r2 = await repo.get_by_idempotency_key("oms:c2")
        assert r1 is not None and r2 is not None
        assert r1.source_ref_type == DeliverySourceRefType.METER_EVENT_CLUSTER
        assert r1.source_ref_id != r2.source_ref_id

        # HTTP 503 surfaces retryable OMS_HTTP_ERROR
        oms_err = OmsHttpPublisher(
            endpoint_url="https://err.oms.utility.example/api/outages",
            http_client=http_client,
            delivery_executor=executor,
        )
        assert (
            await oms_err.publish_outages((o1,), idempotency_key="oms:err:503")
        ).unwrap_err().code == "OMS_HTTP_ERROR"

        # Non-OUTAGE MeterEvent (single or mixed batch) fails closed with NON_OUTAGE_METER_EVENT
        tamper = MeterEvent.from_inbound(
            InboundMeterEvent(
                external_event_id="ext-tamper-1",
                meter_serial="MTR-9",
                hes_vendor=HesVendor.LANDIS_GYR.value,
                detected_at_utc=_utc(4),
                event_category=MeterEventCategory.TAMPER,
                severity=MeterEventSeverity.SINGLE_METER,
            )
        ).unwrap()
        assert (
            await oms.publish_outages((tamper,), idempotency_key="oms:tamper:1")
        ).unwrap_err().code == "NON_OUTAGE_METER_EVENT"
        assert (
            await oms.publish_outages((o1, tamper), idempotency_key="oms:mixed:1")
        ).unwrap_err().code == "NON_OUTAGE_METER_EVENT"

        # Cross-batch redelivery with different correlation_id succeeds idempotently (no payload mismatch)
        first_pub = (
            await oms.publish_outages((o1,), idempotency_key="oms:xbatch:1", correlation_id="b-1")
        ).unwrap()
        second_pub = (
            await oms.publish_outages((o1,), idempotency_key="oms:xbatch:1", correlation_id="b-2")
        ).unwrap()
        assert first_pub.was_idempotent_replay is False
        assert second_pub.was_idempotent_replay is True

        # Long feeder_id fallback cluster source_ref_id stays strictly <= 128 chars
        long_feeder = "FDR-" + ("X" * 124)
        o_long_1 = MeterEvent.from_inbound(
            InboundMeterEvent(
                external_event_id="ext-long-1",
                meter_serial="MTR-L1",
                hes_vendor=HesVendor.LANDIS_GYR.value,
                detected_at_utc=_utc(4),
                event_category=MeterEventCategory.OUTAGE,
                severity=MeterEventSeverity.FEEDER,
                feeder_id=long_feeder,
            )
        ).unwrap()
        o_long_2 = MeterEvent.from_inbound(
            InboundMeterEvent(
                external_event_id="ext-long-2",
                meter_serial="MTR-L2",
                hes_vendor=HesVendor.LANDIS_GYR.value,
                detected_at_utc=_utc(4),
                event_category=MeterEventCategory.OUTAGE,
                severity=MeterEventSeverity.FEEDER,
                feeder_id=long_feeder,
            )
        ).unwrap()
        (await oms.publish_outages((o_long_1, o_long_2), idempotency_key="oms:long:1")).unwrap()
        long_entry = await repo.get_by_idempotency_key("oms:long:1")
        assert long_entry is not None
        assert len(long_entry.source_ref_id) <= 128

        # Explicit cluster_ref_id > 128 chars is bounded safely
        (
            await oms.publish_outages(
                (o1, o2),
                idempotency_key="oms:longcluster:1",
                cluster_ref_id="C" * 160,
            )
        ).unwrap()
        explicit_long = await repo.get_by_idempotency_key("oms:longcluster:1")
        assert explicit_long is not None
        assert len(explicit_long.source_ref_id) == 128
