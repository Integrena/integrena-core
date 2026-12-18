"""Entity-specific record ingestor Strategy Port, Registry, and shared pure field parsers."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from typing import Protocol

from energy.entities.models import CanonicalSyncEntityType
from seedwork import DomainError, JsonDict, Result, ValidationError


def str_or_none(raw: object) -> str | None:
    """Return a trimmed non-empty string or None."""
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    return None


def first_present_value(record: JsonDict, *keys: str) -> object:
    """Return the first value that is neither None nor a blank string (preserves invalid types)."""
    for key in keys:
        val = record.get(key)
        if val is None or (isinstance(val, str) and not val.strip()):
            continue
        return val
    return None


def first_non_empty_str(record: JsonDict, *keys: str) -> str | None:
    """Return the first trimmed non-empty string value among candidate keys."""
    for key in keys:
        val = str_or_none(record.get(key))
        if val is not None:
            return val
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


def parse_optional_decimal(
    raw: object,
    *,
    field_name: str,
) -> Result[Decimal | None, ValidationError]:
    """Parse an optional numeric value into a finite Decimal without magic sentinels."""
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return Result.ok(None)
    if isinstance(raw, bool):
        return Result.fail(
            ValidationError(
                code="INVALID_DECIMAL_VALUE",
                message=f"Field '{field_name}' cannot be boolean.",
                remediation_hint=f"Supply a finite numeric value for '{field_name}'.",
            )
        )
    try:
        parsed = raw if isinstance(raw, Decimal) else Decimal(str(raw).strip())
    except InvalidOperation:
        return Result.fail(
            ValidationError(
                code="INVALID_DECIMAL_VALUE",
                message=f"Field '{field_name}' is not a valid decimal number.",
                remediation_hint=f"Fix upstream numeric formatting for '{field_name}'.",
            )
        )
    if not parsed.is_finite():
        return Result.fail(
            ValidationError(
                code="INVALID_DECIMAL_VALUE",
                message=f"Field '{field_name}' must be finite.",
                remediation_hint=f"Remove NaN/Infinity values from '{field_name}'.",
            )
        )
    return Result.ok(parsed)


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


def parse_optional_datetime_result(
    raw: object,
    *,
    field_name: str,
) -> Result[datetime | None, ValidationError]:
    """Strictly parse an optional ISO-8601 timestamp into UTC or fail on malformed input."""
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return Result.ok(None)
    if not isinstance(raw, str):
        return Result.fail(
            ValidationError(
                code="INVALID_TIMESTAMP_VALUE",
                message=f"Field '{field_name}' must be an ISO-8601 string.",
                remediation_hint=f"Provide a valid ISO-8601 timestamp for '{field_name}'.",
            )
        )
    try:
        parsed = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
    except ValueError:
        return Result.fail(
            ValidationError(
                code="INVALID_TIMESTAMP_VALUE",
                message=f"Field '{field_name}' is not a valid ISO-8601 timestamp.",
                remediation_hint=f"Provide a valid ISO-8601 timestamp for '{field_name}'.",
            )
        )
    return Result.ok(
        parsed.astimezone(UTC) if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
    )


def parse_strenum[E: StrEnum](
    raw: object,
    enum_cls: type[E],
    default: E,
    *,
    aliases: dict[str, E] | None = None,
) -> E:
    """Resolve a raw string into a StrEnum member with optional normalized aliases."""
    if isinstance(raw, str) and raw.strip():
        norm = raw.strip().upper()
        if aliases and norm in aliases:
            return aliases[norm]
        for member in enum_cls:
            if member.value.upper() == norm:
                return member
    return default


def parse_strenum_result[E: StrEnum](
    raw: object,
    enum_cls: type[E],
    default: E,
    *,
    field_name: str,
    aliases: dict[str, E] | None = None,
) -> Result[E, ValidationError]:
    """Resolve a raw value into a StrEnum, applying default only when absent/blank."""
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return Result.ok(default)
    if not isinstance(raw, str):
        return Result.fail(
            ValidationError(
                code="INVALID_ENUM_VALUE",
                message=f"Field '{field_name}' must be a string.",
                remediation_hint=f"Use a valid {enum_cls.__name__} value for '{field_name}'.",
            )
        )
    norm = raw.strip().upper()
    if aliases and norm in aliases:
        return Result.ok(aliases[norm])
    for member in enum_cls:
        if member.value.upper() == norm:
            return Result.ok(member)
    allowed = ", ".join(m.value for m in enum_cls)
    return Result.fail(
        ValidationError(
            code="INVALID_ENUM_VALUE",
            message=f"Unsupported value for '{field_name}'. Expected one of: {allowed}.",
            remediation_hint=f"Normalize upstream '{field_name}' to one of: {allowed}.",
        )
    )


def parse_optional_strenum[E: StrEnum](
    raw: object,
    enum_cls: type[E],
) -> E | None:
    """Resolve an optional string into a StrEnum member or return None."""
    if isinstance(raw, str) and raw.strip():
        norm = raw.strip().upper()
        for member in enum_cls:
            if member.value.upper() == norm:
                return member
    return None


def parse_optional_strenum_result[E: StrEnum](
    raw: object,
    enum_cls: type[E],
    *,
    field_name: str,
) -> Result[E | None, ValidationError]:
    """Strictly resolve an optional string into a StrEnum member or fail on unknown values."""
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return Result.ok(None)
    if not isinstance(raw, str):
        return Result.fail(
            ValidationError(
                code="INVALID_ENUM_VALUE",
                message=f"Field '{field_name}' must be a string.",
                remediation_hint=f"Use a valid {enum_cls.__name__} value for '{field_name}'.",
            )
        )
    norm = raw.strip().upper()
    for member in enum_cls:
        if member.value.upper() == norm:
            return Result.ok(member)
    allowed = ", ".join(m.value for m in enum_cls)
    return Result.fail(
        ValidationError(
            code="INVALID_ENUM_VALUE",
            message=f"Unsupported value for '{field_name}'. Expected one of: {allowed}.",
            remediation_hint=f"Normalize upstream '{field_name}' to one of: {allowed}.",
        )
    )


def parse_int_result(
    raw: object,
    default: int,
    *,
    field_name: str,
) -> Result[int, ValidationError]:
    """Parse an integer field, applying default only when absent/blank."""
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return Result.ok(default)
    if isinstance(raw, bool):
        return Result.fail(
            ValidationError(
                code="INVALID_INTEGER_VALUE",
                message=f"Field '{field_name}' cannot be boolean.",
                remediation_hint=f"Supply an integer for '{field_name}'.",
            )
        )
    if isinstance(raw, int):
        return Result.ok(raw)
    if isinstance(raw, str):
        cleaned = raw.strip()
        try:
            return Result.ok(int(cleaned))
        except ValueError:
            pass
    return Result.fail(
        ValidationError(
            code="INVALID_INTEGER_VALUE",
            message=f"Field '{field_name}' must be an integer.",
            remediation_hint=f"Supply an integer for '{field_name}'.",
        )
    )


def parse_bool_result(
    raw: object,
    default: bool,
    *,
    field_name: str,
) -> Result[bool, ValidationError]:
    """Parse a boolean field, applying default only when absent/blank."""
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return Result.ok(default)
    if isinstance(raw, bool):
        return Result.ok(raw)
    if isinstance(raw, str):
        norm = raw.strip().lower()
        if norm in ("true", "1", "yes"):
            return Result.ok(True)
        if norm in ("false", "0", "no"):
            return Result.ok(False)
    return Result.fail(
        ValidationError(
            code="INVALID_BOOLEAN_VALUE",
            message=f"Field '{field_name}' must be a boolean.",
            remediation_hint=f"Supply true/false for '{field_name}'.",
        )
    )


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
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
    ) -> Result[None, DomainError]: ...


class EntityRecordIngestorRegistry:
    """Open/Closed Strategy registry routing records to entity-specific normalized table handlers."""

    def __init__(self, ingestors: tuple[EntityRecordIngestorPort, ...] = ()) -> None:
        self._handlers: dict[str, EntityRecordIngestorPort] = {}
        for ingestor in ingestors:
            self.register(ingestor)

    def register(self, ingestor: EntityRecordIngestorPort) -> None:
        self._handlers[str(ingestor.entity_type).strip().upper()] = ingestor

    def resolve(self, entity_type: str) -> EntityRecordIngestorPort | None:
        return self._handlers.get(str(entity_type).strip().upper())


__all__ = [
    "EntityRecordIngestorPort",
    "EntityRecordIngestorRegistry",
    "first_non_empty_str",
    "parse_bool_result",
    "parse_datetime",
    "parse_decimal",
    "parse_int_result",
    "parse_optional_datetime_result",
    "parse_optional_decimal",
    "parse_optional_strenum",
    "parse_optional_strenum_result",
    "parse_strenum",
    "parse_strenum_result",
    "str_or_default",
    "str_or_none",
]
