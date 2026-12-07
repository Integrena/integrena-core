"""Distributed trace domain exports."""

from integrena_runtime.strace.domain.enums import (
    DEAD_LETTERED_TRACE_STATUS,
    REJECTED_TRACE_STATUS,
    TERMINAL_FAILURE_TRACE_STATUSES,
    TraceEventType,
    TraceStatus,
)
from integrena_runtime.strace.domain.lineage import (
    HasTraceLineageFields,
    TraceLineageContext,
    TraceLineageItemDTO,
    TraceReplayMetadata,
    TraceStageAttemptRow,
    aggregate_trace_lineage_attempts,
    extract_deepest_lineage_context,
)
from integrena_runtime.strace.domain.replay import (
    TraceBulkReplayFailureItemDTO,
    TraceBulkReplayResultDTO,
    TraceReplayResultDTO,
)
from integrena_runtime.strace.domain.trace_event import (
    TracedAggregateRoot,
    TraceErrorDetails,
    TraceEvent,
)

__all__ = [
    "DEAD_LETTERED_TRACE_STATUS",
    "REJECTED_TRACE_STATUS",
    "TERMINAL_FAILURE_TRACE_STATUSES",
    "HasTraceLineageFields",
    "TraceBulkReplayFailureItemDTO",
    "TraceBulkReplayResultDTO",
    "TraceErrorDetails",
    "TraceEvent",
    "TraceEventType",
    "TraceLineageContext",
    "TraceLineageItemDTO",
    "TraceReplayMetadata",
    "TraceReplayResultDTO",
    "TraceStageAttemptRow",
    "TraceStatus",
    "TracedAggregateRoot",
    "aggregate_trace_lineage_attempts",
    "extract_deepest_lineage_context",
]
