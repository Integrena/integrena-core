"""Shared validation, pagination, ILIKE escaping, and base session holder for Ops Read queries."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession

from energy.entities.repositories._validation import validate_aware_utc

SERIAL_CHUNK_SIZE = 5000


def validate_pagination(limit: int, offset: int = 0) -> tuple[int, int]:
    """Validate bounded pagination parameters for cockpit read queries."""
    if isinstance(limit, bool) or limit <= 0 or limit > 500:
        raise ValueError("limit must be an int between 1 and 500")
    if isinstance(offset, bool) or offset < 0:
        raise ValueError("offset must be a non-negative int")
    return (limit, offset)


def require_aware_utc(ts: datetime | None, *, field_name: str) -> datetime | None:
    """Validate an optional timestamp is timezone-aware UTC."""
    if ts is None:
        return None
    err = validate_aware_utc(ts, field_name=field_name)
    if err is not None:
        raise ValueError(err.message)
    return ts


def escape_ilike(raw: str) -> str:
    """Escape PostgreSQL ILIKE wildcard metacharacters (\\, %, _) for literal substring matching."""
    escaped = raw.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


class _OpsReadBase:
    """Base holder providing the injected read-only AsyncSession to query mixins."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session
