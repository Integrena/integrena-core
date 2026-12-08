"""Single-flight OAuth2 Client Credentials token manager with SSRF protection & 401 rotation."""

from __future__ import annotations

import asyncio
import json
import math
import ssl
import time
from collections.abc import Callable
from dataclasses import dataclass, field

import httpx
import structlog

from canonical import DomainError, Result
from connectors.transports.http_retry import DEFAULT_TRANSIENT_STATUS_CODES
from connectors.transports.http_ssrf import (
    ResponseTooLargeError,
    SsrfPinnedConnectionError,
    find_ssl_error,
    read_bounded_response_bytes,
)
from connectors.transports.response_parsing import validate_endpoint_url_format
from security import (
    AsyncHostResolverPort,
    HostResolverPort,
    SsrfPolicy,
    sanitize_url_for_logging,
    scrub_string_value,
    validate_target_url_async,
)

logger = structlog.get_logger(__name__)

DEFAULT_MAX_OAUTH2_RESPONSE_BYTES = 64 * 1024  # 64 KiB
_CONSERVATIVE_OAUTH2_EXPIRES_FALLBACK_SECONDS = 60.0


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
                body_bytes = await read_bounded_response_bytes(
                    resp, max_bytes=self._max_response_bytes
                )
        except SsrfPinnedConnectionError as exc:
            logger.error(
                "oauth2_token_ssrf_blocked",
                token_url=safe_url,
                error=exc.domain_error.message,
            )
            return Result.fail(exc.domain_error)
        except ResponseTooLargeError:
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
                    retryable=False,
                )
            )
        except (ssl.SSLError, httpx.HTTPError, OSError) as exc:
            ssl_cause = find_ssl_error(exc)
            if ssl_cause is not None:
                safe_ssl = scrub_string_value(str(ssl_cause))
                logger.error("oauth2_token_tls_error", token_url=safe_url, error=safe_ssl)
                return Result.fail(
                    DomainError(
                        code="HTTP_TLS_ERROR",
                        message=f"OAuth2 token TLS handshake failed: {safe_ssl}",
                        remediation_hint="Verify IdP CA bundle, server SAN, and oauth2_mtls_config.",
                        retryable=False,
                    )
                )
            safe_err = scrub_string_value(str(exc))
            logger.error("oauth2_token_network_error", token_url=safe_url, error=safe_err)
            return Result.fail(
                DomainError(
                    code="OAUTH2_TOKEN_FETCH_FAILED",
                    message=f"OAuth2 token request failed: {safe_err}",
                    remediation_hint="Verify identity provider connectivity and credentials.",
                    retryable=True,
                )
            )

        if not (200 <= status_code < 300):
            is_transient = status_code in DEFAULT_TRANSIENT_STATUS_CODES
            logger.error("oauth2_token_rejected", token_url=safe_url, status_code=status_code)
            return Result.fail(
                DomainError(
                    code="OAUTH2_TOKEN_REJECTED",
                    message=f"OAuth2 token endpoint returned HTTP {status_code}.",
                    remediation_hint="Verify client_id, client_secret, scope, and direct token_url.",
                    retryable=is_transient,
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


__all__ = [
    "DEFAULT_MAX_OAUTH2_RESPONSE_BYTES",
    "OAuth2ClientCredentialsConfig",
    "OAuth2SingleFlightTokenManager",
]
