"""SRP unit tests for ResilientHttpClient OAuth2, TLS, size cap, and URL/header guards."""

from __future__ import annotations

import ssl

import httpx
import pytest

from http_client import (
    CircuitBreakerConfig,
    EndpointCircuitBreaker,
    HttpRetryPolicy,
    OAuth2ClientCredentialsConfig,
    ResilientHttpClient,
    validate_endpoint_url_format,
    validate_reserved_headers,
)

from ._transport_ledger_fakes import StaticResolver


@pytest.mark.unit
async def test_resilient_http_client_oauth2_tls_failure_maps_to_non_retryable_tls_error() -> None:
    def _tls_fail(req: httpx.Request) -> httpx.Response:
        cause = ssl.SSLCertVerificationError("idp cert expired")
        raise httpx.ConnectError("TLS handshake failed", request=req) from cause

    async with ResilientHttpClient(
        resolver=StaticResolver(),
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
        resolver=StaticResolver(),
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
async def test_resilient_http_client_blocks_oauth2_ssrf_token_url() -> None:
    async with ResilientHttpClient(
        resolver=StaticResolver(),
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
        resolver=StaticResolver(),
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
        resolver=StaticResolver(),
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
        resolver=StaticResolver(),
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
        resolver=StaticResolver(),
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
        resolver=StaticResolver(),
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
        resolver=StaticResolver(),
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
