"""Entity-specific record ingestor Strategy Port, Registry, and shared pure field parsers."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Protocol

from canonical import CanonicalSyncEntityType
from seedwork import DomainError, JsonDict, Result


def str_or_none(raw: object) -> str | None:
    """Return a trimmed non-empty string or None."""
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    return None


def str_or_default(raw: object, default: str) -> str:
    """Return a trimmed non-empty string or the provided fallback default."""
    val = str_or_none(raw)
    return val if val is not None else default


def parse_decimal(raw: object, default: Decimal) -> Decimal:
    """Parse an int, float, or numeric string into a finite Decimal without raising."""
    parsed: Decimal | None = None
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        try:
            parsed = Decimal(str(raw))
        except InvalidOperation:
            return default
    elif isinstance(raw, str) and raw.strip():
        try:
            parsed = Decimal(raw.strip())
        except InvalidOperation:
            return default
    if parsed is None or not parsed.is_finite():
        return default
    return parsed


def parse_datetime(raw: object, fallback: datetime) -> datetime:
    """Parse an ISO-8601 timestamp string into timezone-aware UTC datetime."""
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
            return (
                parsed.astimezone(UTC) if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
            )
        except ValueError:
            return fallback
    return fallback


class EntityRecordIngestorPort(Protocol):
    """Strategy port normalizing and persisting one entity type into its canonical table."""

    @property
    def entity_type(self) -> CanonicalSyncEntityType: ...

    async def ingest_record(
        self,
        *,
        record: JsonDict,
        correlation_id: str,
        now_utc: datetime,
    ) -> Result[None, DomainError]: ...


class EntityRecordIngestorRegistry:
    """Open/Closed Strategy registry routing records to entity-specific normalized table handlers."""

    def __init__(self, ingestors: tuple[EntityRecordIngestorPort, ...] = ()) -> None:
        self._handlers: dict[CanonicalSyncEntityType, EntityRecordIngestorPort] = {}
        for ingestor in ingestors:
            self.register(ingestor)

    def register(self, ingestor: EntityRecordIngestorPort) -> None:
        self._handlers[ingestor.entity_type] = ingestor

    def resolve(self, entity_type: CanonicalSyncEntityType) -> EntityRecordIngestorPort | None:
        return self._handlers.get(entity_type)


__all__ = [
    "EntityRecordIngestorPort",
    "EntityRecordIngestorRegistry",
    "parse_datetime",
    "parse_decimal",
    "str_or_default",
    "str_or_none",
]
