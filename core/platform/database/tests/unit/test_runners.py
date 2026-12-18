"""Unit tests for platform/database session runners and DSN redaction."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from database import (
    DatabaseConfigurationError,
    DatabaseProvider,
    get_async_engine,
    is_postgres_dsn,
    run_db_read,
    run_db_write_result,
)
from database.utils import redact_database_url
from seedwork import DomainError, Result, ValidationError


class _StubRunnerSession(AsyncSession):
    def __init__(self) -> None:
        self.committed = False
        self.rolled_back = False

    async def commit(self) -> None:
        self.committed = True

    async def rollback(self) -> None:
        self.rolled_back = True


class _StubRunnerProvider(DatabaseProvider):
    def __init__(self, session: _StubRunnerSession) -> None:
        self._stub_session = session

    @contextlib.asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        yield self._stub_session

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncSession]:
        try:
            yield self._stub_session
            await self._stub_session.commit()
        except BaseException:
            await self._stub_session.rollback()
            raise


@pytest.mark.unit
def test_redact_database_url_hides_credentials_for_valid_and_malformed_dsns() -> None:
    redacted_valid = redact_database_url("postgresql://admin:super_secret_pw@db.local:5432/cell")
    assert "super_secret_pw" not in redacted_valid
    assert "db.local" in redacted_valid

    redacted_bad_port = redact_database_url(
        "postgresql://admin:super_secret_pw@db.local:badport/cell"
    )
    assert "super_secret_pw" not in redacted_bad_port


@pytest.mark.unit
def test_is_postgres_dsn_handles_invalid_port_without_crashing() -> None:
    assert is_postgres_dsn("postgresql://user:pass@localhost:notaport/db") is False


@pytest.mark.unit
def test_get_async_engine_redacts_password_in_configuration_error() -> None:
    with pytest.raises(DatabaseConfigurationError) as exc_info:
        get_async_engine("mysql://admin:super_secret_pw@db.local:3306/app")
    assert "super_secret_pw" not in str(exc_info.value)
    assert "super_secret_pw" not in (exc_info.value.url or "")


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_db_read_invokes_operation_with_session() -> None:
    fake_session = _StubRunnerSession()
    provider = _StubRunnerProvider(fake_session)

    async def _read(session: AsyncSession) -> str:
        assert session is fake_session
        return "read-ok"

    value = await run_db_read(provider, _read)
    assert value == "read-ok"
    assert fake_session.committed is False
    assert fake_session.rolled_back is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_db_write_result_commits_on_ok() -> None:
    fake_session = _StubRunnerSession()
    provider = _StubRunnerProvider(fake_session)

    async def _op(_session: AsyncSession) -> Result[int, DomainError]:
        return Result.ok(42)

    res = await run_db_write_result(provider, _op)
    assert res.is_ok and res.unwrap() == 42
    assert fake_session.committed is True
    assert fake_session.rolled_back is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_db_write_result_rolls_back_on_err() -> None:
    fake_session = _StubRunnerSession()
    provider = _StubRunnerProvider(fake_session)

    async def _op(_session: AsyncSession) -> Result[int, DomainError]:
        return Result.fail(
            ValidationError(code="BAD", message="invalid", remediation_hint="fix input")
        )

    res = await run_db_write_result(provider, _op)
    assert res.is_err
    assert fake_session.committed is False
    assert fake_session.rolled_back is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_db_write_result_rolls_back_and_reraises_on_exception() -> None:
    fake_session = _StubRunnerSession()
    provider = _StubRunnerProvider(fake_session)

    async def _op(_session: AsyncSession) -> Result[int, DomainError]:
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        await run_db_write_result(provider, _op)
    assert fake_session.committed is False
    assert fake_session.rolled_back is True
