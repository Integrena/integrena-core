"""Flow 2 contracts: outage telemetry micro-batch stats and scheduled escalation sweep DTOs."""

from __future__ import annotations

from dataclasses import dataclass

MAX_SWEEP_BATCH_LIMIT = 2000
MAX_SWEEP_CHUNKS_PER_RUN = 200
OUTAGE_TELEMETRY_TRIGGER_NAME = "outage_telemetry"
DEFAULT_OUTAGE_CONSUMER_GROUP = "integrena-outage-telemetry-workers"
ACTIVITY_PROCESS_OUTAGE_BATCH = "energy.process_outage_batch"
ACTIVITY_SWEEP_OVERDUE_OPEN_OUTAGES = "energy.sweep_overdue_open_outages"


@dataclass(frozen=True)
class OutageTelemetryBatchStats:
    """Metrics produced by one OutageBatchActivities micro-batch execution."""

    received_count: int
    upserted_count: int
    published_count: int
    rejected_count: int
    nacked_count: int = 0


@dataclass(frozen=True)
class OutageEscalationSweepInput:
    """Validated input to OutageEscalationSweepWorkflow (Temporal Schedule every 2 min)."""

    escalation_threshold_seconds: int = 300
    batch_limit: int = 500
    max_chunks_per_run: int = 20
    lease_seconds: int = 120

    def __post_init__(self) -> None:
        if (
            isinstance(self.escalation_threshold_seconds, bool)
            or self.escalation_threshold_seconds < 1
        ):
            raise ValueError("escalation_threshold_seconds must be an int >= 1")
        if (
            isinstance(self.batch_limit, bool)
            or self.batch_limit < 1
            or self.batch_limit > MAX_SWEEP_BATCH_LIMIT
        ):
            raise ValueError(f"batch_limit must be between 1 and {MAX_SWEEP_BATCH_LIMIT}")
        if (
            isinstance(self.max_chunks_per_run, bool)
            or self.max_chunks_per_run < 1
            or self.max_chunks_per_run > MAX_SWEEP_CHUNKS_PER_RUN
        ):
            raise ValueError(f"max_chunks_per_run must be between 1 and {MAX_SWEEP_CHUNKS_PER_RUN}")
        if isinstance(self.lease_seconds, bool) or self.lease_seconds < 10:
            raise ValueError("lease_seconds must be an int >= 10")


@dataclass(frozen=True)
class OutageEscalationChunkResult:
    """Result of one bounded SKIP LOCKED overdue outage sweep chunk."""

    claimed_count: int
    feeder_groups_escalated: int
    single_outages_escalated: int


@dataclass(frozen=True)
class OutageEscalationSweepSummary:
    """Summary returned by OutageEscalationSweepWorkflow."""

    total_claimed: int
    total_feeder_groups: int
    total_single_outages: int
    chunks_executed: int
    has_more: bool = False
