"""Unit tests for platform/connections auth resolution and endpoint validation."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    resolve_connection_auth,
    validate_connection_endpoint_format,
)
from http_client import (
    DistributedOAuth2Config,
    DistributedOAuth2TokenManager,
    OAuth2TokenManagerPort,
    OAuth2TokenRecord,
    OAuth2TokenStorePort,
)
from security import SsrfPolicy
from seedwork import DomainError, NotFoundError, Result


class _StaticSecretProvider:
    def __init__(self, secret: str | None) -> None:
        self._secret = secret

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        if self._secret is None:
            return Result.fail(
                NotFoundError(
                    code="SECRET_NOT_FOUND",
                    message=f"Secret '{secret_ref}' missing.",
                    remediation_hint="Provision the secret.",
                )
            )
        return Result.ok(self._secret)


class _InMemoryOAuth2TokenStore(OAuth2TokenStorePort):
    def __init__(self) -> None:
        self._tokens: dict[str, OAuth2TokenRecord] = {}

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
        res = await refresher(self._tokens.get(connection_id))
        if res.is_ok:
            self._tokens[connection_id] = res.unwrap()
        return res

    async def delete_token(self, connection_id: str) -> Result[bool, DomainError]:
        return Result.ok(self._tokens.pop(connection_id, None) is not None)


class _StubOAuth2Manager(OAuth2TokenManagerPort):
    def __init__(self, token: OAuth2TokenRecord) -> None:
        self._token = token

    async def get_valid_token(
        self, config: DistributedOAuth2Config
    ) -> Result[OAuth2TokenRecord, DomainError]:
        _ = config
        return Result.ok(self._token)

    async def refresh_if_unchanged(
        self,
        config: DistributedOAuth2Config,
        *,
        stale_access_token: str | None = None,
    ) -> Result[OAuth2TokenRecord, DomainError]:
        _ = (config, stale_access_token)
        return Result.ok(self._token)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_resolve_connection_auth_mtls_fails_closed_by_default() -> None:
    res = await resolve_connection_auth(
        connection_id="ig_con_mtls",
        auth_type=ConnectionAuthType.MTLS,
        secret_ref=None,
        secret_provider=None,
    )
    assert res.is_err
    assert res.unwrap_err().code == "MTLS_BUNDLE_UNAVAILABLE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_resolve_connection_auth_mtls_succeeds_when_configured() -> None:
    res = await resolve_connection_auth(
        connection_id="ig_con_mtls",
        auth_type=ConnectionAuthType.MTLS,
        secret_ref=None,
        secret_provider=None,
        mtls_configured=True,
    )
    assert res.is_ok
    assert res.unwrap().headers == {}


@pytest.mark.unit
@pytest.mark.asyncio
async def test_resolve_connection_auth_resolves_basic_json_and_colon_formats() -> None:
    json_res = await resolve_connection_auth(
        connection_id="ig_con_basic",
        auth_type=ConnectionAuthType.BASIC,
        secret_ref="basic_json",
        secret_provider=_StaticSecretProvider('{"username": "svc", "password": "pw"}'),
    )
    assert json_res.is_ok
    assert json_res.unwrap().headers["Authorization"].startswith("Basic ")

    colon_res = await resolve_connection_auth(
        connection_id="ig_con_basic",
        auth_type=ConnectionAuthType.BASIC,
        secret_ref="basic_colon",
        secret_provider=_StaticSecretProvider("svc:pw"),
    )
    assert colon_res.is_ok
    assert colon_res.unwrap().headers == json_res.unwrap().headers

    bad_res = await resolve_connection_auth(
        connection_id="ig_con_basic",
        auth_type=ConnectionAuthType.BASIC,
        secret_ref="basic_bad",
        secret_provider=_StaticSecretProvider("no-colon-here"),
    )
    assert bad_res.is_err
    assert bad_res.unwrap_err().code == "INVALID_BASIC_SECRET"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_resolve_connection_auth_fails_closed_for_json_oauth2_without_manager() -> None:
    res = await resolve_connection_auth(
        connection_id="ig_con_oauth",
        auth_type=ConnectionAuthType.OAUTH2_CC,
        secret_ref="oauth_secret",
        secret_provider=_StaticSecretProvider(
            '{"token_url": "https://idp.example.test/oauth/token", '
            '"client_id": "cid", "client_secret": "super-secret-never-leak"}'
        ),
        oauth2_token_manager=None,
    )
    assert res.is_err
    assert res.unwrap_err().code == "OAUTH2_TOKEN_MANAGER_UNAVAILABLE"
    assert "super-secret-never-leak" not in res.unwrap_err().message


@pytest.mark.unit
@pytest.mark.asyncio
async def test_resolve_connection_auth_exchanges_json_oauth2_via_distributed_manager() -> None:
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    store = _InMemoryOAuth2TokenStore()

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
            secret_provider=_StaticSecretProvider(
                '{"token_url": "http://127.0.0.1:9100/oauth/token", '
                '"client_id": "cid", "client_secret": "csec"}'
            ),
            oauth2_token_manager=mgr,
        )
        assert res.is_ok
        resolved = res.unwrap()
        assert resolved.headers == {"Authorization": "Bearer minted-access-tok"}
        assert resolved.oauth2_config is not None
        assert resolved.access_token == "minted-access-tok"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_resolve_connection_auth_rejects_control_chars_in_oauth2_token() -> None:
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    bad_tok = OAuth2TokenRecord(
        connection_id="ig_con_oauth",
        access_token="tok\r\nX-Injected: 1",
        token_type="Bearer",
        expires_at_utc=now + timedelta(hours=1),
        updated_at_utc=now,
    )
    res = await resolve_connection_auth(
        connection_id="ig_con_oauth",
        auth_type=ConnectionAuthType.OAUTH2_CC,
        secret_ref="oauth_secret",
        secret_provider=_StaticSecretProvider(
            '{"token_url": "https://idp.example.test/oauth/token", '
            '"client_id": "cid", "client_secret": "csec"}'
        ),
        oauth2_token_manager=_StubOAuth2Manager(bad_tok),
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_OAUTH2_TOKEN_HEADER"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_resolve_connection_auth_rejects_oversized_oauth2_token_type() -> None:
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    bad_tok = OAuth2TokenRecord(
        connection_id="ig_con_oauth",
        access_token="valid-token",
        token_type="B" * 33,
        expires_at_utc=now + timedelta(hours=1),
        updated_at_utc=now,
    )
    res = await resolve_connection_auth(
        connection_id="ig_con_oauth",
        auth_type=ConnectionAuthType.OAUTH2_CC,
        secret_ref="oauth_secret",
        secret_provider=_StaticSecretProvider(
            '{"token_url": "https://idp.example.test/oauth/token", '
            '"client_id": "cid", "client_secret": "csec"}'
        ),
        oauth2_token_manager=_StubOAuth2Manager(bad_tok),
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_OAUTH2_TOKEN_HEADER"


@pytest.mark.unit
def test_validate_connection_endpoint_format_accepts_valid_protocols() -> None:
    assert validate_connection_endpoint_format(
        ConnectionProtocol.KAFKA, "redpanda:9092,redpanda-2:9092"
    ).is_ok
    assert validate_connection_endpoint_format(
        ConnectionProtocol.SFTP, "sftp://files.example.internal:22/drops"
    ).is_ok
    assert validate_connection_endpoint_format(
        ConnectionProtocol.REST, "https://api.example.internal"
    ).is_ok


@pytest.mark.unit
def test_validate_connection_endpoint_format_rejects_malformed_endpoints() -> None:
    assert validate_connection_endpoint_format(
        ConnectionProtocol.KAFKA, "https://redpanda:9092"
    ).is_err
    assert validate_connection_endpoint_format(
        ConnectionProtocol.KAFKA, "redpanda:9092,,redpanda-2:9092"
    ).is_err
    assert validate_connection_endpoint_format(
        ConnectionProtocol.SFTP, "sftp://files.example.internal:22/../etc"
    ).is_err
    assert validate_connection_endpoint_format(
        ConnectionProtocol.SFTP, "sftp://files.example.internal:99999/drops"
    ).is_err
    assert validate_connection_endpoint_format(ConnectionProtocol.REST, "redpanda:9092").is_err
    assert validate_connection_endpoint_format(ConnectionProtocol.REST, "https://").is_err


@pytest.mark.unit
def test_validate_connection_endpoint_rejects_embedded_credentials() -> None:
    res_http = validate_connection_endpoint_format(
        ConnectionProtocol.REST, "https://admin:secret@erp.example.internal/api"
    )
    assert res_http.is_err and res_http.unwrap_err().code == "EMBEDDED_URL_CREDENTIALS"
    res_sftp = validate_connection_endpoint_format(
        ConnectionProtocol.SFTP, "sftp://ops:secret@files.example.internal:22/drops"
    )
    assert res_sftp.is_err and res_sftp.unwrap_err().code == "EMBEDDED_URL_CREDENTIALS"
