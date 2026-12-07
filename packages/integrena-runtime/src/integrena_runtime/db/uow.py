"""Centralized Base Unit of Work(single-tenant Utility Cell)."""

from __future__ import annotations

from types import TracebackType
from typing import Self

from sqlalchemy.ext.asyncio import AsyncSession

from integrena_runtime.db.interceptors import intercept_db_errors


class BaseSqlAlchemyUnitOfWork:
    """Centralized ACID Unit of Work with PostgreSQL error translation and commit hooks."""

    session: AsyncSession

    def __init__(self, session: AsyncSession) -> None:
        self.session = session
        self._owns_transaction: bool = False

    async def __aenter__(self) -> Self:
        if not self.session.in_transaction():
            await self.session.begin()
            self._owns_transaction = True
        else:
            self._owns_transaction = False
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        if self._owns_transaction and self.session.in_transaction():
            await self.rollback()

    async def commit(self) -> None:
        try:
            await self._pre_commit()
            async with intercept_db_errors():
                await self.session.flush()
                await self.session.commit()
        except Exception:
            await self.rollback()
            raise
        await self._post_commit()

    async def rollback(self) -> None:
        await self.session.rollback()

    async def _pre_commit(self) -> None:
        """Hook called immediately before flushing and committing."""

    async def _post_commit(self) -> None:
        """Hook called immediately after successful commit."""


__all__ = ["BaseSqlAlchemyUnitOfWork"]
