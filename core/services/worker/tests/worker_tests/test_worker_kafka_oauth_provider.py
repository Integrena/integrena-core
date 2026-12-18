"""Unit tests for _DistributedOAuth2KafkaTokenProvider."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from http_client import DistributedOAuth2Config, OAuth2TokenRecord
from seedwork import DomainError, Result, TransientError
from worker.dependencies import _DistributedOAuth2KafkaTokenProvider


@pytest.mark.asyncio
@pytest.mark.unit
async def test_distributed_oauth2_kafka_token_provider_bridges_token_manager() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)

    class _FakeTokenMgr:
        def __init__(self, *, fail: bool = False) -> None:
            self._fail = fail

        async def get_valid_token(
            self, config: DistributedOAuth2Config
        ) -> Result[OAuth2TokenRecord, DomainError]:
            if self._fail:
                return Result.fail(TransientError(code="IDP_DOWN", message="idp unreachable"))
            return Result.ok(
                OAuth2TokenRecord(
                    connection_id=config.connection_id,
                    access_token="oauth-access-123",
                    expires_at_utc=now + timedelta(minutes=10),
                    updated_at_utc=now,
                )
            )

        async def refresh_if_unchanged(
            self, config: DistributedOAuth2Config, *, stale_access_token: str | None = None
        ) -> Result[OAuth2TokenRecord, DomainError]:
            _ = stale_access_token
            return await self.get_valid_token(config)

    cfg = DistributedOAuth2Config(
        connection_id="ig_conn_oauth",
        token_url="https://idp.example.com/oauth/token",
        client_id="cli-1",
        client_secret="sec-1",
    )
    ok_provider = _DistributedOAuth2KafkaTokenProvider(_FakeTokenMgr(), cfg)
    bearer = await ok_provider.token()
    assert bearer.access_token == "oauth-access-123"
    assert bearer.expires_at_epoch == (now + timedelta(minutes=10)).timestamp()

    fail_provider = _DistributedOAuth2KafkaTokenProvider(_FakeTokenMgr(fail=True), cfg)
    with pytest.raises(RuntimeError, match="IDP_DOWN"):
        await fail_provider.token()


@pytest.mark.asyncio
@pytest.mark.unit
async def test_distributed_oauth2_kafka_token_provider_rotates_revoked_token() -> None:
    now = datetime.now(UTC)

    class _RotatingTokenMgr:
        def __init__(self) -> None:
            self.refresh_calls: list[str | None] = []

        async def get_valid_token(
            self, config: DistributedOAuth2Config
        ) -> Result[OAuth2TokenRecord, DomainError]:
            return Result.ok(
                OAuth2TokenRecord(
                    connection_id=config.connection_id,
                    access_token="tok-initial",
                    expires_at_utc=now + timedelta(minutes=30),
                    updated_at_utc=now,
                )
            )

        async def refresh_if_unchanged(
            self, config: DistributedOAuth2Config, *, stale_access_token: str | None = None
        ) -> Result[OAuth2TokenRecord, DomainError]:
            self.refresh_calls.append(stale_access_token)
            return Result.ok(
                OAuth2TokenRecord(
                    connection_id=config.connection_id,
                    access_token="tok-rotated",
                    expires_at_utc=now + timedelta(minutes=15),
                    updated_at_utc=now,
                )
            )

    cfg = DistributedOAuth2Config(
        connection_id="ig_conn_oauth_rot",
        token_url="https://idp.example.com/oauth/token",
        client_id="cli-1",
        client_secret="sec-1",
    )
    mgr = _RotatingTokenMgr()
    provider = _DistributedOAuth2KafkaTokenProvider(mgr, cfg)
    first = await provider.token()
    assert first.access_token == "tok-initial"
    assert mgr.refresh_calls == []

    # Second call sees same active token -> forces refresh_if_unchanged
    second = await provider.token()
    assert second.access_token == "tok-rotated"
    assert mgr.refresh_calls == ["tok-initial"]
