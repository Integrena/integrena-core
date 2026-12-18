"""Shared constants, enums, and pure parsing/retry helpers for remote disconnect activities."""

from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum
from typing import NoReturn

from temporalio import activity

from energy.entities.models import (
    CalendarEventKind,
    CommandResponseMode,
    CommandTransport,
    DeviceCommandType,
)
from seedwork import DomainError, RateLimitedError, TransientError
from temporal import raise_temporal_for_domain_error, raise_temporal_retryable_error

MORATORIUM_KINDS: frozenset[CalendarEventKind] = frozenset(
    {CalendarEventKind.WEATHER_MORATORIUM, CalendarEventKind.UTILITY_BLACKOUT}
)
BATCH_PAGE_SIZE = 5000
FINALIZE_FLUSH_CHUNK_SIZE = 200
DELIVERY_ALREADY_IN_FLIGHT_CODE = "DELIVERY_ALREADY_IN_FLIGHT"
DELIVERY_STALE_IN_FLIGHT_CODE = "DELIVERY_STALE_IN_FLIGHT_REQUIRES_RECONCILIATION"


class MdmCallbackEventKind(StrEnum):
    """Canonical outbound MDM callback event kinds emitted by remote disconnect activities."""

    COMMAND_RESULT = "COMMAND_RESULT"
    BATCH_COMPLETED = "BATCH_COMPLETED"
    AGGREGATED_FINAL = "AGGREGATED_FINAL"


def is_retryable_delivery_error(err: DomainError) -> bool:
    """Return True when a delivery ledger/transport error should trigger Temporal retry."""
    return (
        isinstance(err, (TransientError, RateLimitedError))
        or bool(err.retryable)
        or err.code == DELIVERY_ALREADY_IN_FLIGHT_CODE
    )


def raise_for_retryable_delivery_error(err: DomainError) -> NoReturn:
    """Translate a retryable delivery error into a retryable Temporal ApplicationError."""
    if err.code == DELIVERY_ALREADY_IN_FLIGHT_CODE:
        raise_temporal_retryable_error(code=err.code, message=err.message)
    raise_temporal_for_domain_error(err)


def ensure_utc(value: datetime | None) -> datetime:
    """Normalize an optional datetime to timezone-aware UTC."""
    if value is None:
        return datetime.now(UTC)
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def parse_optional_iso_utc(raw: object) -> datetime | None:
    """Parse an optional ISO-8601 timestamp string to timezone-aware UTC."""
    if not isinstance(raw, str) or not raw.strip():
        return None
    normalized = raw.strip()
    if normalized.endswith("Z"):
        normalized = f"{normalized[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def parse_command_transport(raw: object, default: CommandTransport) -> CommandTransport:
    """Parse a CommandTransport string falling back to default on invalid/missing values."""
    if isinstance(raw, str) and raw.strip():
        try:
            return CommandTransport(raw.strip().upper())
        except ValueError:
            return default
    return default


def parse_response_mode(raw: object) -> CommandResponseMode:
    """Parse a CommandResponseMode string falling back to AGGREGATED_FINAL."""
    if isinstance(raw, str) and raw.strip():
        try:
            return CommandResponseMode(raw.strip().upper())
        except ValueError:
            return CommandResponseMode.AGGREGATED_FINAL
    return CommandResponseMode.AGGREGATED_FINAL


def parse_command_type(raw: object) -> DeviceCommandType:
    """Parse a DeviceCommandType string falling back to REMOTE_DISCONNECT."""
    if isinstance(raw, str) and raw.strip():
        try:
            return DeviceCommandType(raw.strip().upper())
        except ValueError:
            return DeviceCommandType.REMOTE_DISCONNECT
    return DeviceCommandType.REMOTE_DISCONNECT


def heartbeat_if_active(detail: object) -> None:
    """Emit a Temporal activity heartbeat when executing inside an active activity context."""
    if activity.in_activity():
        activity.heartbeat(detail)
