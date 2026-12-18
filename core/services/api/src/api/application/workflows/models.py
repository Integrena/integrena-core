"""Shared workflow control action status enum and audited outcome DTO."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class WorkflowControlActionStatus(StrEnum):
    """Canonical result statuses returned by audited workflow/schedule control actions."""

    CANCELED = "CANCELED"
    TERMINATED = "TERMINATED"
    PAUSED = "PAUSED"
    ACTIVE = "ACTIVE"
    TRIGGERED = "TRIGGERED"


@dataclass(frozen=True)
class AuditedWorkflowActionDto:
    """Result DTO emitted after fail-closed audit logging and Temporal control execution."""

    status: WorkflowControlActionStatus
    resource_id: str
    audit_log_id: str
