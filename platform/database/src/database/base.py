"""Shared SQLAlchemy 2.0 DeclarativeBase root for domain and platform ORM tables."""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    """Single SQLAlchemy metadata root shared across all deployment cell ORM tables."""


def utc_now() -> datetime:
    """Return the current timezone-aware UTC timestamp for ORM column defaults."""
    return datetime.now(UTC)
