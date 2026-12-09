"""Contracts for durable Temporal replay workflows across Stages 0-3."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from canonical import JsonDict


class ReplayKind(StrEnum):
    """Supported pipeline replay execution modes across Stages 0-3."""

    SLICE_REPLAY = "SLICE_REPLAY"
    BRONZE_REPLAY = "BRONZE_REPLAY"
    QUARANTINE_REPROCESS = "QUARANTINE_REPROCESS"
    DELIVERY_REPLAY = "DELIVERY_REPLAY"


@dataclass(frozen=True)
class ReplayWorkflowInput:
    """Claim-Check safe input passed from Operations API to Temporal commands-erp workers."""

    replay_kind: str
    target_id: str
    correlation_id: str
    actor_subject: str
    reason: str
    artifact_uri: str | None = None
    trace_id: str | None = None
    payload_override: JsonDict | None = None

    def __post_init__(self) -> None:
        if not self.replay_kind.strip():
            raise ValueError("replay_kind must be non-empty")
        if not self.target_id.strip():
            raise ValueError("target_id must be non-empty")
        if not self.actor_subject.strip():
            raise ValueError("actor_subject must be non-empty")
        if not self.reason.strip():
            raise ValueError("reason must be non-empty")


@dataclass(frozen=True)
class ReplayWorkflowOutcomeDto:
    """Durable replay outcome persisted in Temporal execution history."""

    replay_kind: str
    target_id: str
    status: str
    detail: str
    output_artifact_uri: str | None = None
    delivery_ledger_id: str | None = None
    external_ack_id: str | None = None
    promoted_row_count: int = 0
