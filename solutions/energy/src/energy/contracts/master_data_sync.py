"""Deterministic Temporal contracts for Master Data Sync workflows."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class MasterDataSyncInput:
    """Workflow input for ``energy.MasterDataSyncWorkflow`` (manual, scheduled, or webhook).

    Uses the Claim-Check pattern for webhook payloads via ``raw_event_audit_id`` so raw ERP/CIS
    record payloads never cross Temporal's gRPC history limit.
    """

    connection_id: str
    connection_entity_id: str
    trigger_type: str
    correlation_id: str
    sync_run_id: str | None = None
    raw_event_audit_id: str | None = None


@dataclass(frozen=True)
class MasterDataSyncOutcomeDto:
    """Structured workflow outcome recorded for a single Master Data Sync execution."""

    sync_run_id: str
    connection_id: str
    connection_entity_id: str
    status: str
    records_fetched: int
    records_synced: int
    records_failed: int
    next_cursor: str | None = None
    error_detail: str | None = None


__all__ = [
    "MasterDataSyncInput",
    "MasterDataSyncOutcomeDto",
]
