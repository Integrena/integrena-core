"""Tenancy-agnostic async database session provider port."""

from __future__ import annotations

from contextlib import AbstractAsyncContextManager
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession


class SessionProviderPort(Protocol):
    """Single DB session abstraction injected into all core/platform/* and module repositories.

    - Dedicated deployments bind ``DatabaseProvider`` (single isolated PostgreSQL database).
    - Shared deployments bind a scoped session provider applying transaction-local PostgreSQL RLS.
    """

    def session(self) -> AbstractAsyncContextManager[AsyncSession]:
        """Yield a single-transaction session (caller commits/rolls back once via UoW/runner)."""
        ...

    def transaction(self) -> AbstractAsyncContextManager[AsyncSession]:
        """Yield an auto-committing transactional session (commits on exit, rolls back on error)."""
        ...

    def read_only_snapshot_session(self) -> AbstractAsyncContextManager[AsyncSession]:
        """Yield a REPEATABLE READ READ ONLY snapshot transaction."""
        ...


__all__ = ["SessionProviderPort"]
