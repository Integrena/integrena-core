"""Base session and REPEATABLE READ snapshot context manager for SqlAlchemyEnergyOpsStore."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator

from sqlalchemy.ext.asyncio import AsyncSession

from database import SessionProviderPort


class _SqlAlchemyEnergyOpsBase:
    """Base holder providing DatabaseProvider and read-only snapshot transactions."""

    def __init__(self, *, db_provider: SessionProviderPort) -> None:
        self._db_provider = db_provider

    @contextlib.asynccontextmanager
    async def _read_only_snapshot_session(self) -> AsyncIterator[AsyncSession]:
        async with self._db_provider.read_only_snapshot_session() as session:
            yield session
