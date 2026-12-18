"""Layer-1 vertical extension seam Ports injected by ApiHttpPlugin implementations."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from audit import RawEventAudit
from connections import PipelineGraphSpec
from delivery_ledger import DeliveryLedgerEntry
from http_api.ports import (
    PipelineStageStatusDto,
    WorkflowPipelineBatchRecord,
    WorkflowPipelineContext,
)
from seedwork import DomainError, JsonDict, Result
from temporal import WorkflowCategory, WorkflowExecutionSummary


@dataclass(frozen=True)
class CommandSignalTarget:
    """Resolved Temporal workflow IDs and optional matched command ID for a callback signal."""

    workflow_ids: tuple[str, ...] = ()
    matched_command_id: str | None = None


class CommandCorrelationResolverPort(Protocol):
    """Vertical IoC seam resolving inbound webhook SIGNAL_WORKFLOW targets and late callbacks."""

    async def resolve_signal_targets(
        self,
        *,
        endpoint_slug: str,
        bound_connection_id: str | None,
        bound_vendor: str | None,
        signal_name: str,
        correlation_value: str,
    ) -> CommandSignalTarget: ...

    async def record_late_callback(
        self,
        *,
        matched_command_id: str,
        raw_event_id: str,
        correlation_id: str,
        received_at_utc: datetime,
        bronze_uri: str | None,
        parsed_payload: JsonDict | None,
    ) -> Result[bool, DomainError]: ...


class PipelineMetricsProviderPort(Protocol):
    """Vertical IoC seam computing 24h stage metrics for declarative pipeline graphs."""

    async def compute_stage_metrics(
        self,
        specs: Sequence[PipelineGraphSpec],
        *,
        since_utc: datetime,
    ) -> Mapping[str, tuple[PipelineStageStatusDto, ...]]: ...


class DeliveryWorkflowIdResolverPort(Protocol):
    """Vertical IoC seam deriving originating workflow IDs for vertical delivery ledger entries."""

    def derive_workflow_id(self, entry: DeliveryLedgerEntry) -> str | None: ...


class WorkflowPipelineEnricherPort(Protocol):
    """Vertical IoC seam enriching workflow pipeline context with solution-specific records."""

    async def resolve_workflow_context(
        self,
        *,
        workflow_id: str,
        workflow_type: str,
        correlation_id: str | None,
    ) -> WorkflowPipelineContext | None: ...

    def extract_batch_records(
        self,
        *,
        deliveries: Sequence[DeliveryLedgerEntry],
        raw_event: RawEventAudit | None,
        workflow_type: str,
    ) -> tuple[WorkflowPipelineBatchRecord, ...]: ...


@dataclass(frozen=True)
class WorkflowRunPresentation:
    """Optional vertical override for operator-facing workflow run presentation fields."""

    display_name: str | None = None
    category: WorkflowCategory | None = None
    trigger_label: str | None = None
    target_summary: str | None = None


class WorkflowRunPresentationResolverPort(Protocol):
    """Vertical IoC seam resolving workflow ID conventions into operator display metadata."""

    def resolve_workflow_presentation(
        self,
        summary: WorkflowExecutionSummary,
    ) -> WorkflowRunPresentation | None: ...
