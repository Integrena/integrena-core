"""Pure, industry-agnostic workflow correlation helpers shared by API host and plugins."""

from __future__ import annotations

from enum import StrEnum

from temporal import strip_tenant_workflow_prefix as strip_tenant_workflow_prefix

MAX_WORKFLOW_BATCH_RECORDS = 200
WORKFLOW_PREFIX_STREAM = "stream-"
WORKFLOW_PREFIX_SYNC = "sync:"


class WorkflowRecordDeliveryStatus(StrEnum):
    """Display status fallback for workflow pipeline batch records."""

    UNKNOWN = "UNKNOWN"
    SKIPPED = "SKIPPED"
    PENDING = "PENDING"


def extract_workflow_correlation_id(workflow_id: str) -> str:
    """Derive the domain batch/run correlation ID from a Temporal workflow ID."""
    clean = strip_tenant_workflow_prefix(workflow_id)
    if clean.startswith(WORKFLOW_PREFIX_STREAM):
        parts = clean.split("-", 2)
        if len(parts) == 3 and parts[2].strip():
            return parts[2].strip()
    if clean.startswith(WORKFLOW_PREFIX_SYNC):
        parts = clean.split(":")
        if len(parts) >= 4 and parts[3].strip():
            return parts[3].strip()
    return clean
