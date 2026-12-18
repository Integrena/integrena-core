"""Pure zero-mock unit tests for SessionProviderPort structural conformance and runners."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from typing import cast

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from database import (
    DatabaseProvider,
    SessionProviderPort,
    run_db_read,
    run_db_write_result,
)
from seedwork import DomainError, Result, ValidationError


class _RecordingFakeSession:
    def __init__(self) -> None:
        self.committed = 0
        self.rolled_back = 0

    async def commit(self) -> None:
        self.committed += 1

    async def rollback(self) -> None:
        self.rolled_back += 1


class _FakeSessionProvider:
    """Typed in-memory SessionProviderPort fake (zero mocks, zero DatabaseProvider inheritance)."""

    def __init__(self, fake_session: _RecordingFakeSession) -> None:
        self._fake_session = fake_session
        self.session_entries = 0
        self.transaction_entries = 0
        self.snapshot_entries = 0

    @contextlib.asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        self.session_entries += 1
        yield cast("AsyncSession", self._fake_session)

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncSession]:
        self.transaction_entries += 1
        try:
            yield cast("AsyncSession", self._fake_session)
            await self._fake_session.commit()
        except BaseException:
            await self._fake_session.rollback()
            raise

    @contextlib.asynccontextmanager
    async def read_only_snapshot_session(self) -> AsyncIterator[AsyncSession]:
        self.snapshot_entries += 1
        yield cast("AsyncSession", self._fake_session)


@pytest.mark.unit
def test_database_provider_structurally_satisfies_session_provider_port() -> None:
    provider = DatabaseProvider.from_url("postgresql+asyncpg://user:pass@localhost:5432/testdb")
    port: SessionProviderPort = provider
    assert hasattr(port, "session")
    assert hasattr(port, "transaction")
    assert hasattr(port, "read_only_snapshot_session")


@pytest.mark.unit
async def test_run_db_read_accepts_non_database_provider_session_port() -> None:
    fake_session = _RecordingFakeSession()
    provider: SessionProviderPort = _FakeSessionProvider(fake_session)

    async def _op(session: AsyncSession) -> str:
        assert id(session) == id(fake_session)
        return "ok-read"

    value = await run_db_read(provider, _op)
    assert value == "ok-read"
    assert fake_session.committed == 0
    assert fake_session.rolled_back == 0


@pytest.mark.unit
async def test_run_db_write_result_commits_on_ok_for_session_provider_port() -> None:
    fake_session = _RecordingFakeSession()
    provider: SessionProviderPort = _FakeSessionProvider(fake_session)

    async def _op(session: AsyncSession) -> Result[int, DomainError]:
        assert id(session) == id(fake_session)
        return Result.ok(42)

    res = await run_db_write_result(provider, _op)
    assert res.is_ok
    assert res.unwrap() == 42
    assert fake_session.committed == 1
    assert fake_session.rolled_back == 0


@pytest.mark.unit
async def test_run_db_write_result_rolls_back_on_domain_error_for_session_provider_port() -> None:
    fake_session = _RecordingFakeSession()
    provider: SessionProviderPort = _FakeSessionProvider(fake_session)

    async def _op(_session: AsyncSession) -> Result[int, DomainError]:
        return Result.fail(ValidationError(code="BAD", message="invalid"))

    res = await run_db_write_result(provider, _op)
    assert res.is_err
    assert fake_session.committed == 0
    assert fake_session.rolled_back == 1


@pytest.mark.unit
async def test_run_db_write_result_rolls_back_on_exception() -> None:
    fake_session = _RecordingFakeSession()
    provider: SessionProviderPort = _FakeSessionProvider(fake_session)

    async def _boom(_session: AsyncSession) -> Result[int, DomainError]:
        raise RuntimeError("db boom")

    with pytest.raises(RuntimeError, match="db boom"):
        await run_db_write_result(provider, _boom)
    assert fake_session.committed == 0
    assert fake_session.rolled_back == 1


@pytest.mark.unit
async def test_run_db_write_result_rolls_back_on_cancelled_error() -> None:
    fake_session = _RecordingFakeSession()
    provider: SessionProviderPort = _FakeSessionProvider(fake_session)

    async def _cancel(_session: AsyncSession) -> Result[int, DomainError]:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await run_db_write_result(provider, _cancel)
    assert fake_session.committed == 0
    assert fake_session.rolled_back == 1
