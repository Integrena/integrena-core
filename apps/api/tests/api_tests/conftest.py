"""Shared pytest fixtures for apps/api narrow PostgreSQL integration tests."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator

import pytest_asyncio

from database import DatabaseProvider

DEFAULT_PG_URL = "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena"


def create_pg_db_provider() -> DatabaseProvider:
    """Create a DatabaseProvider configured from INTEGRENA_DATABASE_URL."""
    url = os.environ.get("INTEGRENA_DATABASE_URL", DEFAULT_PG_URL)
    return DatabaseProvider.from_url(url)


@pytest_asyncio.fixture
async def db_provider() -> AsyncIterator[DatabaseProvider]:
    """Provide a request-scoped DatabaseProvider bound to the local PostgreSQL test instance."""
    provider = create_pg_db_provider()
    try:
        yield provider
    finally:
        await provider.close()
