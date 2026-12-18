"""Concurrency-safe SessionProviderPort runners shared across platform & module adapters."""

from __future__ import annotations

from collections.abc import Awaitable, Callable

from sqlalchemy.ext.asyncio import AsyncSession

from database.ports import SessionProviderPort
from seedwork import DomainError, Result


class _AbortWriteTransactionError(Exception):
    """Internal control-flow signal instructing SessionProviderPort.transaction() to roll back."""

    def __init__(self, error: DomainError) -> None:
        super().__init__(error.code)
        self.error = error


async def run_db_read[T](
    db_provider: SessionProviderPort,
    fn: Callable[[AsyncSession], Awaitable[T]],
) -> T:
    """Execute a read operation inside an isolated SessionProviderPort session."""
    async with db_provider.session() as session:
        return await fn(session)


async def run_db_write_result[T](
    db_provider: SessionProviderPort,
    fn: Callable[[AsyncSession], Awaitable[Result[T, DomainError]]],
) -> Result[T, DomainError]:
    """Execute a write returning ``Result`` inside ``SessionProviderPort.transaction()``."""
    try:
        async with db_provider.transaction() as session:
            res = await fn(session)
            if res.is_err:
                raise _AbortWriteTransactionError(res.unwrap_err())
            return res
    except _AbortWriteTransactionError as abort:
        return Result.fail(abort.error)
