"""Shared pytest fixtures for Energy API plugin narrow PostgreSQL integration tests."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest_asyncio

from database import DatabaseProvider

from ._pg_ops_fixtures import create_pg_db_provider


@pytest_asyncio.fixture
async def db_provider() -> AsyncIterator[DatabaseProvider]:
    """Provide a request-scoped DatabaseProvider bound to the local PostgreSQL test instance."""
    provider = create_pg_db_provider()
    try:
        yield provider
    finally:
        await provider.close()
