"""Unit tests for DatabaseProvider session-per-operation helpers in energy_store."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from typing import cast

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from database import DatabaseProvider
from energy_store.db_provider_repositories import run_db_read, run_db_write_result
from seedwork import ConflictError, DomainError, Result


class _StubSession:
    def __init__(self) -> None:
        self.committed = False
        self.rolled_back = False

    async def commit(self) -> None:
        self.committed = True

    async def rollback(self) -> None:
        self.rolled_back = True


class _StubProvider:
    def __init__(self, session: _StubSession) -> None:
        self._session = session

    @contextlib.asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        yield cast("AsyncSession", self._session)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_db_read_delegates_without_mutating_transaction() -> None:
    stub_session = _StubSession()
    provider = cast("DatabaseProvider", _StubProvider(stub_session))

    async def _query(_session: AsyncSession) -> str:
        return "ok"

    assert await run_db_read(provider, _query) == "ok"
    assert stub_session.committed is False
    assert stub_session.rolled_back is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_db_write_result_commits_on_ok() -> None:
    stub_session = _StubSession()
    provider = cast("DatabaseProvider", _StubProvider(stub_session))

    async def _write(_session: AsyncSession) -> Result[int, DomainError]:
        return Result.ok(42)

    res = await run_db_write_result(provider, _write)
    assert res.is_ok and res.unwrap() == 42
    assert stub_session.committed is True
    assert stub_session.rolled_back is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_db_write_result_rolls_back_on_err() -> None:
    stub_session = _StubSession()
    provider = cast("DatabaseProvider", _StubProvider(stub_session))

    async def _write(_session: AsyncSession) -> Result[int, DomainError]:
        return Result.fail(
            ConflictError(
                code="CONFLICT",
                message="duplicate",
                remediation_hint="retry",
            )
        )

    res = await run_db_write_result(provider, _write)
    assert res.is_err
    assert stub_session.committed is False
    assert stub_session.rolled_back is True
