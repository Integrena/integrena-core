"""Concurrency-safe DatabaseProvider session runners shared across platform & solution adapters."""

from __future__ import annotations

from collections.abc import Awaitable, Callable

from sqlalchemy.ext.asyncio import AsyncSession

from database.provider import DatabaseProvider
from seedwork import DomainError, Result


async def run_db_read[T](
    db_provider: DatabaseProvider,
    fn: Callable[[AsyncSession], Awaitable[T]],
) -> T:
    """Execute a read operation inside an isolated DatabaseProvider session."""
    async with db_provider.session() as session:
        return await fn(session)


async def run_db_write_result[T](
    db_provider: DatabaseProvider,
    fn: Callable[[AsyncSession], Awaitable[Result[T, DomainError]]],
) -> Result[T, DomainError]:
    """Execute a write returning ``Result`` and commit/rollback in an isolated session."""
    async with db_provider.session() as session:
        try:
            res = await fn(session)
            if res.is_err:
                await session.rollback()
                return res
            await session.commit()
            return res
        except BaseException:
            await session.rollback()
            raise
