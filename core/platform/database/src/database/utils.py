"""Centralized PostgreSQL DSN normalization and PgBouncer helpers."""

from __future__ import annotations

import re
from typing import Final

import asyncpg
from sqlalchemy.engine.url import make_url
from sqlalchemy.exc import ArgumentError, SQLAlchemyError

DEFAULT_TEST_DB_SUFFIX: Final[str] = "_test"
MAINTENANCE_DATABASE_NAME: Final[str] = "postgres"
_URL_CREDENTIALS_RE: Final[re.Pattern[str]] = re.compile(r"://[^/@\s]+@")
DATABASE_CONNECTION_ERRORS: Final[tuple[type[Exception], ...]] = (
    SQLAlchemyError,
    asyncpg.PostgresError,
    OSError,
    TimeoutError,
)


def redact_database_url(raw_url: str) -> str:
    """Return a credential-redacted database URL safe for exceptions and logs."""
    stripped = raw_url.strip()
    if not stripped:
        return ""
    try:
        return make_url(stripped).render_as_string(hide_password=True)
    except (ArgumentError, ValueError):
        return _URL_CREDENTIALS_RE.sub("://***@", stripped)


def is_postgres_dsn(url: str) -> bool:
    """Return True when ``url`` is a SQLAlchemy/PostgreSQL DSN."""
    stripped = url.strip()
    if not stripped:
        return False
    try:
        url_obj = make_url(stripped)
    except (ArgumentError, ValueError):
        return False
    driver = url_obj.drivername
    return driver in ("postgres", "postgresql") or driver.startswith(("postgresql+", "postgres+"))


def normalize_to_asyncpg(url: str) -> str:
    """Normalize a standard postgresql URL to use the asyncpg driver natively."""
    if not url:
        return url

    url_obj = make_url(url)
    if url_obj.drivername in ("postgres", "postgresql"):
        return url_obj.set(drivername="postgresql+asyncpg").render_as_string(hide_password=False)
    return url


def normalize_to_standard_postgres(url: str) -> str:
    """Normalize any PostgreSQL dialect/driver URL back to standard postgresql://."""
    if not url or not is_postgres_dsn(url):
        return url

    url_obj = make_url(url)
    if url_obj.drivername != "postgresql":
        return url_obj.set(drivername="postgresql").render_as_string(hide_password=False)
    return url


def extract_database_name(url: str) -> str:
    """Extract the logical database name from a SQLAlchemy/PostgreSQL DSN."""
    if not url:
        return ""
    url_obj = make_url(url)
    return (url_obj.database or "").strip("/")


def rewrite_dsn_to_test_db(url: str, suffix: str = DEFAULT_TEST_DB_SUFFIX) -> str:
    """Rewrite a PostgreSQL DSN so its database name targets an isolated ``*_test`` DB."""
    if not url or not is_postgres_dsn(url):
        return url

    url_obj = make_url(url)
    db_name = (url_obj.database or "").strip("/")
    if not db_name:
        redacted = url_obj.render_as_string(hide_password=True)
        raise ValueError(f"PostgreSQL DSN is missing a database name: {redacted}")
    if db_name == "test" or db_name.endswith(suffix):
        return url

    return url_obj.set(database=f"{db_name}{suffix}").render_as_string(hide_password=False)


def build_maintenance_dsn(url: str, maintenance_db: str = MAINTENANCE_DATABASE_NAME) -> str:
    """Build a standard PostgreSQL maintenance DSN (default ``postgres``) for admin DDL."""
    if not url:
        return url

    url_obj = make_url(url)
    driver = "postgresql" if is_postgres_dsn(url) else url_obj.drivername
    return url_obj.set(drivername=driver, database=maintenance_db).render_as_string(
        hide_password=False
    )


def pgbouncer_transaction_connect_args() -> dict[str, int | dict[str, str]]:
    """Return asyncpg connect_args safe for PgBouncer transaction pooling mode."""
    return {
        "statement_cache_size": 0,
        "server_settings": {"search_path": "public"},
    }
