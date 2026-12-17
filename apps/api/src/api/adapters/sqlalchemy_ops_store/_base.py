"""Base session and REPEATABLE READ snapshot context manager for SqlAlchemyOpsStore."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from database import DatabaseProvider


class _SqlAlchemyOpsBase:
    """Base holder providing DatabaseProvider and read-only snapshot transactions."""

    def __init__(self, *, db_provider: DatabaseProvider) -> None:
        self._db_provider = db_provider

    @contextlib.asynccontextmanager
    async def _read_only_snapshot_session(self) -> AsyncIterator[AsyncSession]:
        async with self._db_provider.session() as session, session.begin():
            await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
            yield session
