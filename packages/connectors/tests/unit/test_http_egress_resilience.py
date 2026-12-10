"""SRP unit tests for HTTP error classifier, rate-limit header parsing, and DistributedOAuth2TokenManager."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from canonical import (
    ConnectionAuthType,
    OAuth2TokenRecord,
    OAuth2TokenStorePort,
)
from connectors.discovery import resolve_connection_auth
from connectors.ports import HttpResponseSnapshot
from connectors.transports import (
    CircuitBreakerConfig,
    CircuitState,
    ConflictStrategy,
    DistributedOAuth2Config,
    DistributedOAuth2TokenManager,
    EndpointCircuitBreaker,
    HttpAuthExpiredError,
    HttpAuthForbiddenError,
    HttpConflictError,
    HttpRateLimitedError,
    HttpRetryPolicy,
    HttpTransientError,
    HttpUpstreamError,
    HttpValidationError,
    OAuth2GrantType,
    OutboundFailureCategory,
    ResilientHttpClient,
    build_http_domain_error,
    classify_http_status,
    parse_oauth2_secret_config,
    parse_rate_limit_headers,
    to_domain_error,
)
from connectors.transports.response_parsing import build_http_status_failure
from security import SsrfPolicy
from seedwork import DomainError, Result


class _InMemoryLockingOAuth2TokenStore(OAuth2TokenStorePort):
    """Test double simulating PostgreSQL ``SELECT ... FOR UPDATE`` serialization."""

    def __init__(self, initial: OAuth2TokenRecord | None = None) -> None:
        self._lock = asyncio.Lock()
        self._tokens: dict[str, OAuth2TokenRecord] = {}
        if initial is not None:
            self._tokens[initial.connection_id] = initial
        self.lock_acquisitions = 0

    async def get_token(self, connection_id: str) -> OAuth2TokenRecord | None:
        return self._tokens.get(connection_id)

    async def refresh_under_lock(
        self,
        connection_id: str,
        refresher: Callable[
            [OAuth2TokenRecord | None],
            Awaitable[Result[OAuth2TokenRecord, DomainError]],
        ],
    ) -> Result[OAuth2TokenRecord, DomainError]:
        async with self._lock:
            self.lock_acquisitions += 1
            current = self._tokens.get(connection_id)
            res = await refresher(current)
            if res.is_ok:
                self._tokens[connection_id] = res.unwrap()
            return res

    async def delete_token(self, connection_id: str) -> Result[bool, DomainError]:
        return Result.ok(self._tokens.pop(connection_id, None) is not None)


@pytest.mark.unit
def test_parse_rate_limit_headers_prefers_retry_after_seconds() -> None:
    headers = {"Retry-After": "45", "X-RateLimit-Reset": "90"}
    assert parse_rate_limit_headers(headers) == 45.0


@pytest.mark.unit
def test_parse_rate_limit_headers_parses_x_ratelimit_reset_epoch() -> None:
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    reset_epoch = str(int((now + timedelta(seconds=75)).timestamp()))
    assert parse_rate_limit_headers({"X-RateLimit-Reset": reset_epoch}, now_utc=now) == 75.0


@pytest.mark.unit
def test_parse_rate_limit_headers_parses_ratelimit_reset_delta_clamped() -> None:
    assert parse_rate_limit_headers({"RateLimit-Reset": "9999"}, max_wait_seconds=300.0) == 300.0


@pytest.mark.unit
def test_classify_http_status_returns_none_for_2xx() -> None:
    assert classify_http_status(200) is None
    assert classify_http_status(204) is None


@pytest.mark.unit
def test_classify_http_status_maps_429_with_retry_after() -> None:
    cls = classify_http_status(429, headers={"X-RateLimit-Reset": "18"})
    assert cls is not None
    assert cls.category is OutboundFailureCategory.RATE_LIMITED
    assert cls.retryable is True
    assert cls.retry_after_seconds == 18.0
    err = to_domain_error(cls, operation="Fetch", target_url="https://api.utility.test")
    assert err.code == "HTTP_429"
    assert err.retryable is True
    assert err.retry_after_seconds == 18.0


@pytest.mark.unit
def test_classify_http_status_handles_409_conflict_strategies() -> None:
    strict = classify_http_status(409, conflict_strategy=ConflictStrategy.FAIL)
    assert strict is not None
    assert strict.category is OutboundFailureCategory.CONFLICT
    assert strict.is_idempotent_success is False
    strict_err = build_http_domain_error(
        409,
        operation="upsert_meter",
        target_url="https://erp.utility.test/meters",
        conflict_strategy=ConflictStrategy.FAIL,
    )
    assert isinstance(strict_err, HttpConflictError)

    idempotent = classify_http_status(409, conflict_strategy=ConflictStrategy.IDEMPOTENT_SUCCESS)
    assert idempotent is not None
    assert idempotent.category is OutboundFailureCategory.CONFLICT_IDEMPOTENT
    assert idempotent.is_idempotent_success is True
    assert (
        build_http_domain_error(
            409,
            operation="upsert_meter",
            target_url="https://erp.utility.test/meters",
            conflict_strategy=ConflictStrategy.IDEMPOTENT_SUCCESS,
        )
        is None
    )
    with pytest.raises(ValueError, match="idempotent-success"):
        to_domain_error(
            idempotent,
            operation="upsert_meter",
            target_url="https://erp.utility.test/meters",
        )


@pytest.mark.unit
@pytest.mark.parametrize(
    ("status_code", "expected_cat", "expected_retryable"),
    [
        (401, OutboundFailureCategory.AUTH_EXPIRED, False),
        (403, OutboundFailureCategory.AUTH_FORBIDDEN, False),
        (400, OutboundFailureCategory.VALIDATION_ERROR, False),
        (422, OutboundFailureCategory.VALIDATION_ERROR, False),
        (404, OutboundFailureCategory.TERMINAL, False),
        (408, OutboundFailureCategory.TRANSIENT, True),
        (502, OutboundFailureCategory.TRANSIENT, True),
        (503, OutboundFailureCategory.TRANSIENT, True),
    ],
)
def test_classify_http_status_maps_standard_codes(
    status_code: int,
    expected_cat: OutboundFailureCategory,
    expected_retryable: bool,
) -> None:
    cls = classify_http_status(status_code)
    assert cls is not None
    assert cls.category is expected_cat
    assert cls.retryable is expected_retryable


@pytest.mark.unit
@pytest.mark.parametrize(
    ("status_code", "expected_cls"),
    [
        (401, HttpAuthExpiredError),
        (403, HttpAuthForbiddenError),
        (429, HttpRateLimitedError),
        (503, HttpTransientError),
        (400, HttpValidationError),
        (404, HttpUpstreamError),
    ],
)
def test_build_http_domain_error_returns_typed_http_error_subclasses(
    status_code: int,
    expected_cls: type[DomainError],
) -> None:
    err = build_http_domain_error(
        status_code,
        operation="fetch_entities",
        target_url="https://erp.utility.internal/api/entities",
        headers={"Retry-After": "12"} if status_code == 429 else None,
    )
    assert isinstance(err, expected_cls)


@pytest.mark.asyncio
async def test_resilient_http_client_429_does_not_trip_circuit_breaker() -> None:
    def _handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={"X-RateLimit-Reset": "45"}, json={"error": "slow"})

    breaker = EndpointCircuitBreaker(
        CircuitBreakerConfig(failure_threshold=1, recovery_timeout_seconds=60.0)
    )
    client = ResilientHttpClient(
        ssrf_policy=SsrfPolicy(allow_http=True, allow_loopback=True),
        retry_policy=HttpRetryPolicy(max_retries=0, max_wait_seconds=120.0),
        circuit_breaker=breaker,
        transport=httpx.MockTransport(_handler),
    )
    try:
        res = await client.request("GET", "http://127.0.0.1:9100/enterprise/discovery/entities")
        assert res.is_ok
        snap = res.unwrap()
        assert snap.status_code == 429
        assert snap.retry_after_seconds == 45.0
        assert breaker.state is CircuitState.CLOSED
    finally:
        await client.aclose()


@pytest.mark.unit
def test_parse_oauth2_secret_config_returns_none_for_static_bearer() -> None:
    res = parse_oauth2_secret_config(connection_id="ig_con_1", raw_secret="plain-static-token")
    assert res.is_ok
    assert res.unwrap() is None


@pytest.mark.unit
def test_parse_oauth2_secret_config_parses_refresh_token_json() -> None:
    raw = (
        '{"token_url": "https://idp.utility.test/oauth/token", '
        '"client_id": "cid", "client_secret": "csec", '
        '"refresh_token": "rt-0", "scope": "read:meters"}'
    )
    res = parse_oauth2_secret_config(connection_id="ig_con_1", raw_secret=raw)
    assert res.is_ok
    cfg = res.unwrap()
    assert cfg is not None
    assert cfg.grant_type is OAuth2GrantType.REFRESH_TOKEN
    assert cfg.initial_refresh_token == "rt-0"
    assert cfg.scope == "read:meters"


@pytest.mark.asyncio
async def test_distributed_oauth2_fast_path_skips_lock_for_fresh_token() -> None:
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    cached = OAuth2TokenRecord(
        connection_id="ig_con_1",
        access_token="fresh-token",
        expires_at_utc=now + timedelta(minutes=30),
        updated_at_utc=now - timedelta(minutes=5),
    )
    store = _InMemoryLockingOAuth2TokenStore(cached)
    http_calls = 0

    def _handler(_request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        return httpx.Response(200, json={"access_token": "unused", "expires_in": 3600})

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as http_client:
        mgr = DistributedOAuth2TokenManager(
            token_store=store,
            http_client=http_client,
            ssrf_policy=SsrfPolicy(allow_http=True, allow_loopback=True),
            clock=lambda: now,
        )
        cfg = DistributedOAuth2Config(
            connection_id="ig_con_1",
            token_url="http://127.0.0.1:9100/oauth/token",
            client_id="cid",
            client_secret="csec",
            proactive_buffer_seconds=900.0,
        )
        res = await mgr.get_valid_token(cfg)
        assert res.is_ok
        assert res.unwrap().access_token == "fresh-token"
        assert store.lock_acquisitions == 0
        assert http_calls == 0


@pytest.mark.asyncio
async def test_distributed_oauth2_single_use_refresh_token_serializes_concurrent_callers() -> None:
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    expiring = OAuth2TokenRecord(
        connection_id="ig_con_1",
        access_token="old-token",
        refresh_token="rt-single-use-1",
        expires_at_utc=now + timedelta(minutes=5),
        updated_at_utc=now - timedelta(minutes=55),
    )
    store = _InMemoryLockingOAuth2TokenStore(expiring)
    http_calls = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        assert "rt-single-use-1" in request.content.decode("utf-8")
        return httpx.Response(
            200,
            json={
                "access_token": "new-token-2",
                "refresh_token": "rt-single-use-2",
                "expires_in": 3600,
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as http_client:
        mgr = DistributedOAuth2TokenManager(
            token_store=store,
            http_client=http_client,
            ssrf_policy=SsrfPolicy(allow_http=True, allow_loopback=True),
            clock=lambda: now,
        )
        cfg = DistributedOAuth2Config(
            connection_id="ig_con_1",
            token_url="http://127.0.0.1:9100/oauth/token",
            client_id="cid",
            client_secret="csec",
            grant_type=OAuth2GrantType.REFRESH_TOKEN,
            proactive_buffer_seconds=900.0,
        )
        results = await asyncio.gather(
            mgr.get_valid_token(cfg),
            mgr.get_valid_token(cfg),
            mgr.get_valid_token(cfg),
        )
        assert all(r.is_ok and r.unwrap().access_token == "new-token-2" for r in results)
        assert http_calls == 1
        persisted = await store.get_token("ig_con_1")
        assert persisted is not None
        assert persisted.refresh_token == "rt-single-use-2"


@pytest.mark.asyncio
async def test_distributed_oauth2_reactive_401_reuses_already_rotated_token() -> None:
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    already_rotated = OAuth2TokenRecord(
        connection_id="ig_con_1",
        access_token="rotated-by-pod-a",
        expires_at_utc=now + timedelta(minutes=50),
        updated_at_utc=now,
    )
    store = _InMemoryLockingOAuth2TokenStore(already_rotated)
    http_calls = 0

    def _handler(_request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        return httpx.Response(200, json={"access_token": "should-not-call", "expires_in": 3600})

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as http_client:
        mgr = DistributedOAuth2TokenManager(
            token_store=store,
            http_client=http_client,
            ssrf_policy=SsrfPolicy(allow_http=True, allow_loopback=True),
            clock=lambda: now,
        )
        cfg = DistributedOAuth2Config(
            connection_id="ig_con_1",
            token_url="http://127.0.0.1:9100/oauth/token",
            client_id="cid",
            client_secret="csec",
        )
        res = await mgr.refresh_if_unchanged(
            cfg,
            stale_access_token="old-revoked-token",
        )
        assert res.is_ok
        assert res.unwrap().access_token == "rotated-by-pod-a"
        assert http_calls == 0


@pytest.mark.asyncio
async def test_distributed_oauth2_invalid_grant_returns_non_retryable_error() -> None:
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    store = _InMemoryLockingOAuth2TokenStore()

    def _handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, json={"error": "invalid_grant", "error_description": "revoked"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as http_client:
        mgr = DistributedOAuth2TokenManager(
            token_store=store,
            http_client=http_client,
            ssrf_policy=SsrfPolicy(allow_http=True, allow_loopback=True),
            clock=lambda: now,
        )
        cfg = DistributedOAuth2Config(
            connection_id="ig_con_1",
            token_url="http://127.0.0.1:9100/oauth/token",
            client_id="cid",
            client_secret="csec",
            grant_type=OAuth2GrantType.REFRESH_TOKEN,
            initial_refresh_token="revoked-rt",
        )
        res = await mgr.get_valid_token(cfg)
        assert res.is_err
        err = res.unwrap_err()
        assert err.code == "OAUTH2_INVALID_GRANT"
        assert err.retryable is False


@pytest.mark.asyncio
async def test_resolve_connection_auth_fails_closed_for_json_oauth2_without_manager() -> None:
    class _SecretProvider:
        def get_secret(self, key: str) -> Result[str, DomainError]:
            _ = key
            return Result.ok(
                '{"token_url": "https://idp.utility.test/oauth/token", '
                '"client_id": "cid", "client_secret": "super-secret-never-leak"}'
            )

    res = await resolve_connection_auth(
        connection_id="ig_con_oauth",
        auth_type=ConnectionAuthType.OAUTH2_CC,
        secret_ref="oauth_secret",
        secret_provider=_SecretProvider(),
        oauth2_token_manager=None,
    )
    assert res.is_err
    assert res.unwrap_err().code == "OAUTH2_TOKEN_MANAGER_UNAVAILABLE"
    assert "super-secret-never-leak" not in res.unwrap_err().message


@pytest.mark.asyncio
async def test_resolve_connection_auth_exchanges_json_oauth2_via_distributed_manager() -> None:
    class _SecretProvider:
        def get_secret(self, key: str) -> Result[str, DomainError]:
            _ = key
            return Result.ok(
                '{"token_url": "http://127.0.0.1:9100/oauth/token", '
                '"client_id": "cid", "client_secret": "csec"}'
            )

    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    store = _InMemoryLockingOAuth2TokenStore()

    def _handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"access_token": "minted-access-tok", "expires_in": 3600})

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as http_client:
        mgr = DistributedOAuth2TokenManager(
            token_store=store,
            http_client=http_client,
            ssrf_policy=SsrfPolicy(allow_http=True, allow_loopback=True),
            clock=lambda: now,
        )
        res = await resolve_connection_auth(
            connection_id="ig_con_oauth",
            auth_type=ConnectionAuthType.OAUTH2_CC,
            secret_ref="oauth_secret",
            secret_provider=_SecretProvider(),
            oauth2_token_manager=mgr,
        )
        assert res.is_ok
        resolved = res.unwrap()
        assert resolved.headers == {"Authorization": "Bearer minted-access-tok"}
        assert resolved.oauth2_config is not None
        assert resolved.access_token == "minted-access-tok"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_resilient_http_retries_500_ignoring_rate_limit_reset_header() -> None:
    attempts = 0

    def _handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(500, headers={"X-RateLimit-Reset": "60"})
        return httpx.Response(200, json={"ok": True})

    async with ResilientHttpClient(
        transport=httpx.MockTransport(_handler),
        retry_policy=HttpRetryPolicy(
            max_retries=1,
            base_backoff_seconds=0.0,
            max_wait_seconds=1.0,
            max_inline_wait_seconds=1.0,
            jitter_ratio=0.0,
        ),
        ssrf_policy=SsrfPolicy(allow_http=True, allow_loopback=True),
    ) as client:
        res = await client.request("GET", "http://127.0.0.1:9100/meters")
        assert res.is_ok
        assert res.unwrap().status_code == 200
        assert attempts == 2


@pytest.mark.unit
@pytest.mark.asyncio
async def test_resilient_http_does_not_retry_non_idempotent_post_503_with_rate_limit_reset() -> (
    None
):
    attempts = 0

    def _handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(503, headers={"X-RateLimit-Reset": "1"})

    async with ResilientHttpClient(
        transport=httpx.MockTransport(_handler),
        retry_policy=HttpRetryPolicy(
            max_retries=2,
            base_backoff_seconds=0.0,
            max_wait_seconds=1.0,
            max_inline_wait_seconds=5.0,
            jitter_ratio=0.0,
        ),
        ssrf_policy=SsrfPolicy(allow_http=True, allow_loopback=True),
    ) as client:
        res = await client.request("POST", "http://127.0.0.1:9100/commands")
        assert res.is_ok
        assert res.unwrap().status_code == 503
        assert attempts == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_resilient_http_preserves_long_429_retry_after_through_status_failure() -> None:
    def _handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={"Retry-After": "300"}, text="too many requests")

    async with ResilientHttpClient(
        transport=httpx.MockTransport(_handler),
        retry_policy=HttpRetryPolicy(
            max_retries=1,
            base_backoff_seconds=0.0,
            max_wait_seconds=60.0,
            max_inline_wait_seconds=5.0,
            jitter_ratio=0.0,
        ),
        ssrf_policy=SsrfPolicy(allow_http=True, allow_loopback=True),
    ) as client:
        res = await client.request("GET", "http://127.0.0.1:9100/meters")
        assert res.is_ok
        snapshot = res.unwrap()
        assert snapshot.retry_after_seconds == pytest.approx(300.0)
        failure = build_http_status_failure(
            error_code_prefix="TEST",
            target_label="Meters API",
            snapshot=snapshot,
            resp_json={},
        )
        assert isinstance(failure.error, HttpRateLimitedError)
        assert failure.error.retry_after_seconds == pytest.approx(300.0)
        assert failure.retry_after_seconds == pytest.approx(300.0)


@pytest.mark.unit
def test_build_http_status_failure_redacts_pem_key_before_truncation() -> None:
    pem_body = (
        "-----BEGIN PRIVATE KEY-----\n"
        + ("MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC0" * 10)
        + "\n-----END PRIVATE KEY-----"
    )
    snapshot = HttpResponseSnapshot(
        status_code=500,
        body_bytes=f"upstream failed with {pem_body}".encode(),
        headers={},
        url="https://user:superpass@api.utility.test/meters?api_key=secret123",
        attempts=1,
    )
    failure = build_http_status_failure(
        error_code_prefix="TEST",
        target_label="Meters API",
        snapshot=snapshot,
        resp_json={},
    )
    assert isinstance(failure.error, HttpTransientError)
    assert "MIIEvQIBADAN" not in failure.error.message
    assert "BEGIN PRIVATE KEY" not in failure.error.message
    assert "superpass" not in failure.error.target_url
    assert "secret123" not in failure.error.target_url
