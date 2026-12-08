"""Domain enums for distributed business tracing."""

from __future__ import annotations

from enum import StrEnum


class TraceStatus(StrEnum):
    """Generic lifecycle status of a distributed trace across stages."""

    PENDING = "PENDING"
    STARTED = "STARTED"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


class TraceEventType(StrEnum):
    """Canonical event types for immutable audit ledger trace events."""

    RECEIVED = "RECEIVED"
    STARTED = "STARTED"
    PROCESSING_SUCCESSFUL = "PROCESSING_SUCCESSFUL"
    PROCESSING_FAILED = "PROCESSING_FAILED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    REPLAY_TRIGGERED = "REPLAY_TRIGGERED"


DEAD_LETTERED_TRACE_STATUS = "DEAD_LETTERED"
REJECTED_TRACE_STATUS = "REJECTED"
TERMINAL_FAILURE_TRACE_STATUSES: frozenset[str] = frozenset(
    {
        TraceStatus.FAILED.value,
        DEAD_LETTERED_TRACE_STATUS,
        REJECTED_TRACE_STATUS,
    }
)
