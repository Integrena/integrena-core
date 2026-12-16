"""Single-flight OAuth2 Client Credentials token manager with SSRF protection & 401 rotation."""

from __future__ import annotations

import asyncio
import json
import math
import ssl
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Protocol

import httpx
import structlog

from http_client.error_classifier import (
    InvalidResponsePayloadError,
    classify_http_status,
    to_domain_error,
)
from http_client.response_parsing import validate_endpoint_url_format
from http_client.tls import build_default_tls_context
from security import (
    AsyncHostResolverPort,
    HostResolverPort,
    SsrfPolicy,
    sanitize_url_for_logging,
    scrub_string_value,
    validate_target_url_async,
)
from security.http_ssrf import (
    ResponseTooLargeError,
    SsrfPinnedAsyncTransport,
    SsrfPinnedConnectionError,
    find_ssl_error,
    read_bounded_response_bytes,
)
from seedwork import (
    AuthenticationError,
    DomainError,
    PayloadTooLargeError,
    Result,
    TransientError,
    UpstreamFailureError,
    ValidationError,
)

logger = structlog.get_logger(__name__)

DEFAULT_MAX_OAUTH2_RESPONSE_BYTES = 64 * 1024  # 64 KiB
DEFAULT_PROACTIVE_REFRESH_BUFFER_SECONDS = 900.0  # 15 minutes
_CONSERVATIVE_OAUTH2_EXPIRES_FALLBACK_SECONDS = 60.0


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class OAuth2TokenRecord:
    """Cached OAuth2 token pair for a connection (secrets excluded from repr)."""

    connection_id: str
    access_token: str = field(repr=False)
    expires_at_utc: datetime
    updated_at_utc: datetime
    refresh_token: str | None = field(default=None, repr=False)
    token_type: str = "Bearer"

    def __post_init__(self) -> None:
        if not self.connection_id.strip():
            raise ValueError("connection_id must be non-empty")
        if not self.access_token.strip():
            raise ValueError("access_token must be non-empty")
        if not self.token_type.strip():
            raise ValueError("token_type must be non-empty")
        if self.expires_at_utc.tzinfo is None or self.expires_at_utc.utcoffset() is None:
            raise ValueError("expires_at_utc must be timezone-aware UTC")
        if self.updated_at_utc.tzinfo is None or self.updated_at_utc.utcoffset() is None:
            raise ValueError("updated_at_utc must be timezone-aware UTC")
        object.__setattr__(self, "expires_at_utc", self.expires_at_utc.astimezone(UTC))
        object.__setattr__(self, "updated_at_utc", self.updated_at_utc.astimezone(UTC))


class OAuth2TokenStorePort(Protocol):
    """Encrypted OAuth2 token cache & distributed row-lock coordinator for outbound HTTP clients."""

    async def get_token(self, connection_id: str) -> OAuth2TokenRecord | None: ...

    async def refresh_under_lock(
        self,
        connection_id: str,
        refresher: Callable[
            [OAuth2TokenRecord | None],
            Awaitable[Result[OAuth2TokenRecord, DomainError]],
        ],
    ) -> Result[OAuth2TokenRecord, DomainError]: ...

    async def delete_token(self, connection_id: str) -> Result[bool, DomainError]: ...


class OAuth2GrantType(StrEnum):
    """Supported OAuth2 outbound token grant types."""

    CLIENT_CREDENTIALS = "client_credentials"
    REFRESH_TOKEN = "refresh_token"


@dataclass(frozen=True)
class DistributedOAuth2Config:
    """Validated cross-worker OAuth2 configuration supporting client_credentials & refresh_token."""

    connection_id: str
    token_url: str
    client_id: str
    client_secret: str = field(repr=False)
    grant_type: OAuth2GrantType = OAuth2GrantType.CLIENT_CREDENTIALS
    initial_refresh_token: str | None = field(default=None, repr=False)
    scope: str | None = None
    proactive_buffer_seconds: float = DEFAULT_PROACTIVE_REFRESH_BUFFER_SECONDS

    def __post_init__(self) -> None:
        if not self.connection_id.strip():
            raise ValueError("connection_id must be non-empty")
        validate_endpoint_url_format(self.token_url, field_name="token_url")
        if not self.client_id.strip():
            raise ValueError("client_id must be non-empty")
        if not self.client_secret.strip():
            raise ValueError("client_secret must be non-empty")
        if not math.isfinite(self.proactive_buffer_seconds) or self.proactive_buffer_seconds < 0.0:
            raise ValueError("proactive_buffer_seconds must be finite and >= 0.0")


def parse_oauth2_secret_config(
    *,
    connection_id: str,
    raw_secret: str,
) -> Result[DistributedOAuth2Config | None, DomainError]:
    """Parse a JSON OAuth2 credential secret, returning ``None`` for plain static bearer tokens."""
    stripped = raw_secret.strip()
    if not stripped.startswith("{"):
        return Result.ok(None)
    try:
        parsed: object = json.loads(stripped)
    except ValueError as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_OAUTH2_SECRET_CONFIG",
                message=f"OAuth2 secret payload is malformed JSON: {exc}",
                remediation_hint=(
                    "Store valid JSON with token_url, client_id, and client_secret (or a plain bearer token)."
                ),
            )
        )
    if not isinstance(parsed, dict):
        return Result.fail(
            ValidationError(
                code="INVALID_OAUTH2_SECRET_CONFIG",
                message="OAuth2 secret JSON payload must be an object.",
                remediation_hint="Provide a JSON object with token_url, client_id, client_secret.",
            )
        )
    token_url = parsed.get("token_url")
    client_id = parsed.get("client_id")
    client_secret = parsed.get("client_secret")
    if (
        not isinstance(token_url, str)
        or not isinstance(client_id, str)
        or not isinstance(client_secret, str)
    ):
        return Result.fail(
            ValidationError(
                code="INVALID_OAUTH2_SECRET_CONFIG",
                message="OAuth2 secret JSON requires string fields 'token_url', 'client_id', and 'client_secret'.",
                remediation_hint="Verify the secret_store JSON keys for this OAuth2 connection.",
            )
        )
    raw_grant = parsed.get("grant_type")
    grant_str = (
        raw_grant.strip().lower()
        if isinstance(raw_grant, str) and raw_grant.strip()
        else (
            OAuth2GrantType.REFRESH_TOKEN.value
            if isinstance(parsed.get("refresh_token"), str) and str(parsed["refresh_token"]).strip()
            else OAuth2GrantType.CLIENT_CREDENTIALS.value
        )
    )
    try:
        grant_type = OAuth2GrantType(grant_str)
    except ValueError:
        return Result.fail(
            ValidationError(
                code="INVALID_OAUTH2_SECRET_CONFIG",
                message=f"Unsupported OAuth2 grant_type '{grant_str}'.",
                remediation_hint="Use 'client_credentials' or 'refresh_token'.",
            )
        )
    raw_refresh = parsed.get("refresh_token")
    initial_refresh = (
        raw_refresh.strip() if isinstance(raw_refresh, str) and raw_refresh.strip() else None
    )
    raw_scope = parsed.get("scope")
    scope = raw_scope.strip() if isinstance(raw_scope, str) and raw_scope.strip() else None
    raw_buf = parsed.get("proactive_buffer_seconds")
    buffer_s = DEFAULT_PROACTIVE_REFRESH_BUFFER_SECONDS
    if raw_buf is not None:
        if isinstance(raw_buf, bool) or not isinstance(raw_buf, int | float):
            return Result.fail(
                ValidationError(
                    code="INVALID_OAUTH2_SECRET_CONFIG",
                    message="proactive_buffer_seconds must be a number.",
                    remediation_hint="Set proactive_buffer_seconds to a non-negative number of seconds.",
                )
            )
        buffer_s = float(raw_buf)
    try:
        cfg = DistributedOAuth2Config(
            connection_id=connection_id,
            token_url=token_url.strip(),
            client_id=client_id.strip(),
            client_secret=client_secret.strip(),
            grant_type=grant_type,
            initial_refresh_token=initial_refresh,
            scope=scope,
            proactive_buffer_seconds=buffer_s,
        )
    except ValueError as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_OAUTH2_SECRET_CONFIG",
                message=f"Invalid OAuth2 secret configuration: {exc}",
                remediation_hint="Correct the OAuth2 credential secret in secret_store.",
            )
        )
    return Result.ok(cfg)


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
                resp_headers = dict(resp.headers)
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
                PayloadTooLargeError(
                    code="HTTP_RESPONSE_TOO_LARGE",
                    message=(
                        f"OAuth2 token response exceeded ceiling of {self._max_response_bytes} bytes."
                    ),
                    remediation_hint="Verify OAuth2 token endpoint URL.",
                )
            )
        except (ssl.SSLError, httpx.HTTPError, OSError) as exc:
            ssl_cause = find_ssl_error(exc)
            if ssl_cause is not None:
                safe_ssl = scrub_string_value(str(ssl_cause))
                logger.error("oauth2_token_tls_error", token_url=safe_url, error=safe_ssl)
                return Result.fail(
                    UpstreamFailureError(
                        code="HTTP_TLS_ERROR",
                        message=f"OAuth2 token TLS handshake failed: {safe_ssl}",
                        remediation_hint="Verify IdP CA bundle, server SAN, and oauth2_mtls_config.",
                    )
                )
            safe_err = scrub_string_value(str(exc))
            logger.error("oauth2_token_network_error", token_url=safe_url, error=safe_err)
            return Result.fail(
                TransientError(
                    code="OAUTH2_TOKEN_FETCH_FAILED",
                    message=f"OAuth2 token request failed: {safe_err}",
                    remediation_hint="Verify identity provider connectivity and credentials.",
                )
            )

        classification = classify_http_status(status_code, headers=resp_headers)
        if classification is not None:
            logger.error("oauth2_token_rejected", token_url=safe_url, status_code=status_code)
            return Result.fail(
                to_domain_error(
                    classification,
                    operation="oauth2_token_fetch",
                    target_url=safe_url,
                    code_override=None if status_code == 429 else "OAUTH2_TOKEN_REJECTED",
                    message_override=f"OAuth2 token endpoint returned HTTP {status_code}.",
                    remediation_hint_override=(
                        "Respect upstream IdP rate limits and Retry-After headers."
                        if status_code == 429
                        else "Verify client_id, client_secret, scope, and direct token_url."
                    ),
                )
            )
        try:
            body: object = json.loads(body_bytes.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            return Result.fail(
                InvalidResponsePayloadError(
                    code="OAUTH2_INVALID_RESPONSE",
                    message=(
                        f"OAuth2 token response was not valid UTF-8 JSON: "
                        f"{scrub_string_value(str(exc))}"
                    ),
                    remediation_hint="Inspect OAuth2 token endpoint response.",
                    target_url=safe_url,
                )
            )
        if not isinstance(body, dict) or not isinstance(body.get("access_token"), str):
            return Result.fail(
                InvalidResponsePayloadError(
                    code="OAUTH2_INVALID_RESPONSE",
                    message="OAuth2 token response missing string 'access_token'.",
                    remediation_hint="Verify OAuth2 token endpoint contract.",
                    target_url=safe_url,
                )
            )
        token_val = str(body["access_token"]).strip()
        if not token_val:
            return Result.fail(
                InvalidResponsePayloadError(
                    code="OAUTH2_INVALID_RESPONSE",
                    message="OAuth2 token response returned an empty 'access_token'.",
                    remediation_hint="Verify identity provider token issuance configuration.",
                    target_url=safe_url,
                )
            )
        expires_in = _parse_oauth2_expires_in(body.get("expires_in"))
        self._access_token = token_val
        self._expires_at = self._clock() + expires_in
        return Result.ok(token_val)


class OAuth2TokenManagerPort(Protocol):
    """Port for distributed OAuth2 client-credentials token lookup and 401 rotation."""

    async def get_valid_token(
        self,
        config: DistributedOAuth2Config,
    ) -> Result[OAuth2TokenRecord, DomainError]: ...

    async def refresh_if_unchanged(
        self,
        config: DistributedOAuth2Config,
        *,
        stale_access_token: str | None = None,
    ) -> Result[OAuth2TokenRecord, DomainError]: ...


class DistributedOAuth2TokenManager:
    """Cross-worker OAuth2 token coordinator backed by PostgreSQL ``SELECT ... FOR UPDATE``.

    Eliminates single-use refresh-token races across horizontally scaled distributed worker pods:
    1. Tier 1 (Lock-Free Fast Path): returns cached DB token when ``now < expires_at - buffer``.
    2. Tier 2 (Coordinated Double-Checked Lock): serializes on ``OAuth2TokenStorePort.refresh_under_lock``,
       re-checks whether another pod already rotated past ``stale_access_token`` or refreshed
       within the proactive buffer, exchanges at the IdP with SSRF pinning + bounded streaming,
       performs non-null refresh-token merge, and persists atomically under the lock.
    """

    def __init__(
        self,
        *,
        token_store: OAuth2TokenStorePort,
        http_client: httpx.AsyncClient,
        ssrf_policy: SsrfPolicy | None = None,
        resolver: AsyncHostResolverPort | HostResolverPort | None = None,
        max_response_bytes: int = DEFAULT_MAX_OAUTH2_RESPONSE_BYTES,
        clock: Callable[[], datetime] = _utc_now,
        owns_http_client: bool = False,
    ) -> None:
        if max_response_bytes <= 0:
            raise ValueError("max_response_bytes must be positive")
        self._store = token_store
        self._http_client = http_client
        self._ssrf_policy = ssrf_policy or SsrfPolicy()
        self._resolver = resolver
        self._max_response_bytes = max_response_bytes
        self._clock = clock
        self._owns_http_client = owns_http_client

    @classmethod
    def create(
        cls,
        *,
        token_store: OAuth2TokenStorePort,
        ssrf_policy: SsrfPolicy | None = None,
        resolver: AsyncHostResolverPort | HostResolverPort | None = None,
        timeout_seconds: float = 10.0,
        max_response_bytes: int = DEFAULT_MAX_OAUTH2_RESPONSE_BYTES,
        clock: Callable[[], datetime] = _utc_now,
    ) -> DistributedOAuth2TokenManager:
        """Construct a self-contained manager with an SSRF-pinned isolated IdP HTTP client."""
        policy = ssrf_policy or SsrfPolicy()
        transport = SsrfPinnedAsyncTransport(
            ssl_context=build_default_tls_context(),
            ssrf_policy=policy,
            resolver=resolver,
        )
        client = httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_seconds),
            transport=transport,
            follow_redirects=False,
            trust_env=False,
        )
        return cls(
            token_store=token_store,
            http_client=client,
            ssrf_policy=policy,
            resolver=resolver,
            max_response_bytes=max_response_bytes,
            clock=clock,
            owns_http_client=True,
        )

    async def aclose(self) -> None:
        """Close the underlying IdP HTTP client if owned by this manager."""
        if self._owns_http_client:
            await self._http_client.aclose()

    def _is_fresh(
        self,
        token: OAuth2TokenRecord,
        config: DistributedOAuth2Config,
        now: datetime,
    ) -> bool:
        return now < (token.expires_at_utc - timedelta(seconds=config.proactive_buffer_seconds))

    async def get_valid_token(
        self,
        config: DistributedOAuth2Config,
    ) -> Result[OAuth2TokenRecord, DomainError]:
        """Return a fresh cached OAuth2 token or coordinate proactive refresh across pods."""
        now = self._clock().astimezone(UTC)
        cached = await self._store.get_token(config.connection_id)
        if cached is not None and self._is_fresh(cached, config, now):
            return Result.ok(cached)

        async def _refresh_if_stale(
            current_token: OAuth2TokenRecord | None,
        ) -> Result[OAuth2TokenRecord, DomainError]:
            locked_now = self._clock().astimezone(UTC)
            if current_token is not None and self._is_fresh(current_token, config, locked_now):
                return Result.ok(current_token)
            return await self._exchange_token(
                config=config,
                current_token=current_token,
                now=locked_now,
            )

        return await self._store.refresh_under_lock(config.connection_id, _refresh_if_stale)

    async def refresh_if_unchanged(
        self,
        config: DistributedOAuth2Config,
        *,
        stale_access_token: str | None = None,
    ) -> Result[OAuth2TokenRecord, DomainError]:
        """Rotate token after HTTP 401 unless another pod already rotated past ``stale_access_token``."""

        async def _rotate_locked(
            current_token: OAuth2TokenRecord | None,
        ) -> Result[OAuth2TokenRecord, DomainError]:
            locked_now = self._clock().astimezone(UTC)
            if (
                stale_access_token is not None
                and current_token is not None
                and current_token.access_token != stale_access_token
                and current_token.expires_at_utc > locked_now
            ):
                return Result.ok(current_token)
            return await self._exchange_token(
                config=config,
                current_token=current_token,
                now=locked_now,
            )

        return await self._store.refresh_under_lock(config.connection_id, _rotate_locked)

    async def _exchange_token(
        self,
        *,
        config: DistributedOAuth2Config,
        current_token: OAuth2TokenRecord | None,
        now: datetime,
    ) -> Result[OAuth2TokenRecord, DomainError]:
        safe_url = sanitize_url_for_logging(config.token_url)
        ssrf_res = await validate_target_url_async(
            config.token_url,
            policy=self._ssrf_policy,
            resolver=self._resolver,
        )
        if ssrf_res.is_err:
            logger.error(
                "distributed_oauth2_ssrf_blocked",
                connection_id=config.connection_id,
                token_url=safe_url,
            )
            return Result.fail(ssrf_res.unwrap_err())

        existing_refresh = (
            current_token.refresh_token
            if current_token is not None and current_token.refresh_token
            else config.initial_refresh_token
        )
        form: dict[str, str] = {
            "grant_type": config.grant_type.value,
            "client_id": config.client_id,
            "client_secret": config.client_secret,
        }
        if config.grant_type is OAuth2GrantType.REFRESH_TOKEN:
            if not existing_refresh:
                return Result.fail(
                    AuthenticationError(
                        code="OAUTH2_MISSING_REFRESH_TOKEN",
                        message=(
                            f"OAuth2 refresh_token grant for connection '{config.connection_id}' "
                            "has no refresh_token available."
                        ),
                        remediation_hint=(
                            "Re-authorize the connection or provide refresh_token in secret_store."
                        ),
                    )
                )
            form["refresh_token"] = existing_refresh
        if config.scope:
            form["scope"] = config.scope

        try:
            async with self._http_client.stream(
                "POST", config.token_url, data=form, follow_redirects=False
            ) as resp:
                status_code = resp.status_code
                resp_headers = dict(resp.headers)
                body_bytes = await read_bounded_response_bytes(
                    resp, max_bytes=self._max_response_bytes
                )
        except SsrfPinnedConnectionError as exc:
            logger.error(
                "distributed_oauth2_ssrf_blocked",
                connection_id=config.connection_id,
                token_url=safe_url,
                error=exc.domain_error.message,
            )
            return Result.fail(exc.domain_error)
        except ResponseTooLargeError:
            logger.error(
                "distributed_oauth2_response_too_large",
                connection_id=config.connection_id,
                token_url=safe_url,
                max_bytes=self._max_response_bytes,
            )
            return Result.fail(
                PayloadTooLargeError(
                    code="HTTP_RESPONSE_TOO_LARGE",
                    message=(
                        f"OAuth2 token response exceeded ceiling of {self._max_response_bytes} bytes."
                    ),
                    remediation_hint="Verify OAuth2 token endpoint URL.",
                )
            )
        except (ssl.SSLError, httpx.HTTPError, OSError) as exc:
            ssl_cause = find_ssl_error(exc)
            if ssl_cause is not None:
                safe_ssl = scrub_string_value(str(ssl_cause))
                logger.error(
                    "distributed_oauth2_tls_error",
                    connection_id=config.connection_id,
                    token_url=safe_url,
                    error=safe_ssl,
                )
                return Result.fail(
                    UpstreamFailureError(
                        code="HTTP_TLS_ERROR",
                        message=f"OAuth2 token TLS handshake failed: {safe_ssl}",
                        remediation_hint="Verify IdP CA bundle and server SAN.",
                    )
                )
            safe_err = scrub_string_value(str(exc))
            logger.error(
                "distributed_oauth2_network_error",
                connection_id=config.connection_id,
                token_url=safe_url,
                error=safe_err,
            )
            return Result.fail(
                TransientError(
                    code="OAUTH2_TOKEN_FETCH_FAILED",
                    message=f"OAuth2 token request failed: {safe_err}",
                    remediation_hint="Verify identity provider connectivity and retry.",
                )
            )

        classification = classify_http_status(status_code, headers=resp_headers, now_utc=now)
        if classification is not None:
            parsed_err_code: str | None = None
            try:
                err_body: object = json.loads(body_bytes.decode("utf-8"))
                if isinstance(err_body, dict) and isinstance(err_body.get("error"), str):
                    parsed_err_code = str(err_body["error"]).strip().lower()
            except (UnicodeDecodeError, ValueError):
                parsed_err_code = None

            if status_code == 400 and parsed_err_code == "invalid_grant":
                logger.error(
                    "distributed_oauth2_invalid_grant",
                    connection_id=config.connection_id,
                    token_url=safe_url,
                )
                return Result.fail(
                    AuthenticationError(
                        code="OAUTH2_INVALID_GRANT",
                        message=(
                            f"OAuth2 token endpoint rejected refresh/grant for connection "
                            f"'{config.connection_id}' with invalid_grant."
                        ),
                        remediation_hint=(
                            "Re-authorize the OAuth2 connection and update its credential secret."
                        ),
                    )
                )

            logger.error(
                "distributed_oauth2_token_rejected",
                connection_id=config.connection_id,
                token_url=safe_url,
                status_code=status_code,
            )
            return Result.fail(
                to_domain_error(
                    classification,
                    operation="oauth2_token_exchange",
                    target_url=safe_url,
                    code_override=None if status_code == 429 else "OAUTH2_TOKEN_REJECTED",
                    message_override=f"OAuth2 token endpoint returned HTTP {status_code}.",
                    remediation_hint_override=(
                        "Respect upstream IdP rate limits and Retry-After headers."
                        if status_code == 429
                        else (
                            "Verify identity provider availability and retry."
                            if classification.retryable
                            else "Verify client_id, client_secret, scope, and token_url."
                        )
                    ),
                )
            )

        try:
            body: object = json.loads(body_bytes.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            return Result.fail(
                InvalidResponsePayloadError(
                    code="OAUTH2_INVALID_RESPONSE",
                    message=(
                        f"OAuth2 token response was not valid UTF-8 JSON: "
                        f"{scrub_string_value(str(exc))}"
                    ),
                    remediation_hint="Inspect OAuth2 token endpoint response.",
                    target_url=safe_url,
                )
            )
        if not isinstance(body, dict) or not isinstance(body.get("access_token"), str):
            return Result.fail(
                InvalidResponsePayloadError(
                    code="OAUTH2_INVALID_RESPONSE",
                    message="OAuth2 token response missing string 'access_token'.",
                    remediation_hint="Verify OAuth2 token endpoint contract.",
                    target_url=safe_url,
                )
            )
        token_val = str(body["access_token"]).strip()
        if not token_val:
            return Result.fail(
                InvalidResponsePayloadError(
                    code="OAUTH2_INVALID_RESPONSE",
                    message="OAuth2 token response returned an empty 'access_token'.",
                    remediation_hint="Verify identity provider token issuance configuration.",
                    target_url=safe_url,
                )
            )
        raw_new_refresh = body.get("refresh_token")
        new_refresh = (
            raw_new_refresh.strip()
            if isinstance(raw_new_refresh, str) and raw_new_refresh.strip()
            else None
        )
        # Non-null merge: preserve existing refresh_token if IdP omits it; rotate if new one returned.
        merged_refresh = new_refresh or existing_refresh
        raw_type = body.get("token_type")
        token_type = (
            raw_type.strip() if isinstance(raw_type, str) and raw_type.strip() else "Bearer"
        )
        expires_in = _parse_oauth2_expires_in(body.get("expires_in"))
        return Result.ok(
            OAuth2TokenRecord(
                connection_id=config.connection_id,
                access_token=token_val,
                refresh_token=merged_refresh,
                token_type=token_type,
                expires_at_utc=now + timedelta(seconds=expires_in),
                updated_at_utc=now,
            )
        )


__all__ = [
    "DEFAULT_MAX_OAUTH2_RESPONSE_BYTES",
    "DEFAULT_PROACTIVE_REFRESH_BUFFER_SECONDS",
    "DistributedOAuth2Config",
    "DistributedOAuth2TokenManager",
    "OAuth2ClientCredentialsConfig",
    "OAuth2GrantType",
    "OAuth2SingleFlightTokenManager",
    "OAuth2TokenManagerPort",
    "OAuth2TokenRecord",
    "OAuth2TokenStorePort",
    "parse_oauth2_secret_config",
]
