"""Co-located CQRS Use Cases for native Temporal Workflow & Schedule inspection and audited controls."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

import structlog

from api.application._validation import (
    validate_audit_resource_id,
    validate_operator_reason,
    validate_optional_run_id,
)
from api.ports import AuthenticatedOperator, OpsStorePort, WorkflowOperationsPort
from audit import (
    OperatorAuditEntry,
    PlatformAuditAction,
)
from connections import (
    ConnectionEntityConfig,
    ConnectionsIdPrefix,
    ConnectionSpec,
)
from seedwork import DomainError, Result
from temporal import (
    WorkflowExecutionDetail,
    WorkflowExecutionPage,
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowSchedulePage,
    WorkflowScheduleSummary,
)

logger = structlog.get_logger(__name__)


class WorkflowCategory(StrEnum):
    """Operator-facing grouping separating business workflows from connection syncs and system jobs."""

    BUSINESS = "BUSINESS"
    CONNECTION_SYNC = "CONNECTION_SYNC"
    SYSTEM = "SYSTEM"


class WorkflowTriggerKind(StrEnum):
    """Primary trigger mechanism for a workflow definition or execution."""

    STREAM = "STREAM"
    SCHEDULED = "SCHEDULED"
    MANUAL = "MANUAL"
    WEBHOOK = "WEBHOOK"
    EVENT = "EVENT"


@dataclass(frozen=True)
class WorkflowCatalogDefinition:
    """Declarative metadata for a registered Temporal workflow type."""

    workflow_type: str
    display_name: str
    category: WorkflowCategory
    trigger_kind: WorkflowTriggerKind
    task_queue: str
    description: str


WORKFLOW_CATALOG: tuple[WorkflowCatalogDefinition, ...] = (
    WorkflowCatalogDefinition(
        workflow_type="energy.OutageBatchWorkflow",
        display_name="Real-Time Outage Processing",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.STREAM,
        task_queue="critical",
        description=(
            "Ingests HES outage telemetry micro-batches, enriches feeder/transformer topology, "
            "and delivers clustered alerts to OMS."
        ),
    ),
    WorkflowCatalogDefinition(
        workflow_type="energy.OutageEscalationSweepWorkflow",
        display_name="Outage Escalation Sweep",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.SCHEDULED,
        task_queue="critical",
        description=(
            "Sweeps overdue open outages and escalates unresolved feeder or transformer incidents."
        ),
    ),
    WorkflowCatalogDefinition(
        workflow_type="energy.MdmHesExtractWorkflow",
        display_name="MDM ↔ HES Interval Extraction",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.MANUAL,
        task_queue="batch",
        description=(
            "Orchestrates multi-HES scatter-gather interval extraction jobs and delivers "
            "validated slices to MDM."
        ),
    ),
    WorkflowCatalogDefinition(
        workflow_type="energy.HesVendorExtractChildWorkflow",
        display_name="HES Vendor Slice Extraction",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.EVENT,
        task_queue="batch",
        description=(
            "Child workflow extracting and validating a single HES vendor interval reading slice."
        ),
    ),
    WorkflowCatalogDefinition(
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        display_name="Credit-Driven Remote Disconnection",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.WEBHOOK,
        task_queue="default",
        description=(
            "Evaluates regulatory windows, Happy Hours, holidays, moratoriums, life-support safety, "
            "and live CIS billing before dispatching remote disconnects to HES."
        ),
    ),
    WorkflowCatalogDefinition(
        workflow_type="energy.MeterAssetSyncWorkflow",
        display_name="Meter Asset Synchronization",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.EVENT,
        task_queue="default",
        description=(
            "Synchronizes meter lifecycle records across ERP, HES, and the canonical registry."
        ),
    ),
    WorkflowCatalogDefinition(
        workflow_type="energy.ServiceOrderSyncWorkflow",
        display_name="Service Order Orchestration",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.EVENT,
        task_queue="default",
        description=(
            "Orchestrates connect/disconnect service orders from CIS/ERP to HES endpoints."
        ),
    ),
    WorkflowCatalogDefinition(
        workflow_type="energy.WorkOrderSyncWorkflow",
        display_name="Work Order Orchestration",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.EVENT,
        task_queue="default",
        description="Synchronizes field maintenance work orders across EAM and OMS.",
    ),
    WorkflowCatalogDefinition(
        workflow_type="energy.ConnectionEntitySyncWorkflow",
        display_name="Connection Entity Sync",
        category=WorkflowCategory.CONNECTION_SYNC,
        trigger_kind=WorkflowTriggerKind.SCHEDULED,
        task_queue="default",
        description=(
            "Syncs canonical entities (Consumers, Premises, Meters, Topology, Orders) from "
            "configured utility connections."
        ),
    ),
    WorkflowCatalogDefinition(
        workflow_type="energy.ReplayWorkflow",
        display_name="Pipeline Stage Replay",
        category=WorkflowCategory.SYSTEM,
        trigger_kind=WorkflowTriggerKind.MANUAL,
        task_queue="default",
        description=(
            "Executes audited replay of failed deliveries, quarantined rows, or extraction slices."
        ),
    ),
)

_WORKFLOW_CATALOG_BY_TYPE: dict[str, WorkflowCatalogDefinition] = {
    item.workflow_type: item for item in WORKFLOW_CATALOG
}
_CAMEL_BOUNDARY_RE = re.compile(r"(?<!^)(?=[A-Z])")
_SYNC_SCHED_ID_RE = re.compile(
    rf"^sync-sched-({ConnectionsIdPrefix.CONNECTION.value}_[a-zA-Z0-9_]+)-({ConnectionsIdPrefix.CONNECTION_ENTITY.value}_[a-zA-Z0-9_]+)$"
)
_SYNC_WF_ID_RE = re.compile(
    rf"^sync:({ConnectionsIdPrefix.CONNECTION.value}_[a-zA-Z0-9_]+):({ConnectionsIdPrefix.CONNECTION_ENTITY.value}_[a-zA-Z0-9_]+)(?:[:\-](.+))?$"
)


def _humanize_workflow_type(workflow_type: str) -> str:
    clean = workflow_type.strip()
    if "." in clean:
        clean = clean.rsplit(".", 1)[-1]
    if clean.endswith("Workflow") and len(clean) > len("Workflow"):
        clean = clean[: -len("Workflow")]
    spaced = _CAMEL_BOUNDARY_RE.sub(" ", clean).replace("_", " ").strip()
    return spaced or workflow_type


def _format_entity_label(raw_name: str) -> str:
    clean = raw_name.strip()
    if not clean:
        return "Entity"
    if "_" in clean:
        return " ".join(part.capitalize() for part in clean.split("_") if part)
    return clean


def _trigger_label_for_kind(kind: WorkflowTriggerKind) -> str:
    match kind:
        case WorkflowTriggerKind.STREAM:
            return "Stream"
        case WorkflowTriggerKind.SCHEDULED:
            return "Scheduled"
        case WorkflowTriggerKind.MANUAL:
            return "Manual"
        case WorkflowTriggerKind.WEBHOOK:
            return "Webhook"
        case WorkflowTriggerKind.EVENT:
            return "Event"


@dataclass(frozen=True)
class ResolvedWorkflowPresentation:
    """Operator-friendly display metadata derived for one workflow run or schedule."""

    display_name: str
    category: WorkflowCategory
    trigger_label: str
    target_summary: str | None = None


@dataclass(frozen=True)
class WorkflowCatalogItemDto:
    """Workflow catalog entry enriched with the latest observed run status."""

    workflow_type: str
    display_name: str
    category: WorkflowCategory
    trigger_kind: WorkflowTriggerKind
    task_queue: str
    description: str
    latest_run_id: str | None = None
    latest_run_status: WorkflowExecutionStatus | None = None
    latest_run_started_at_utc: datetime | None = None


class WorkflowPresentationResolver:
    """Zero-N+1 in-memory resolver mapping raw Temporal IDs to human-readable utility context."""

    def __init__(
        self,
        *,
        connections: Sequence[ConnectionSpec] = (),
        entities: Sequence[ConnectionEntityConfig] = (),
    ) -> None:
        self._connections_by_id: dict[str, ConnectionSpec] = {c.id: c for c in connections}
        self._entities_by_id: dict[str, ConnectionEntityConfig] = {e.id: e for e in entities}
        self._entities_by_schedule: dict[str, ConnectionEntityConfig] = {
            e.temporal_schedule_id: e for e in entities if e.temporal_schedule_id
        }

    def _resolve_sync_pair(
        self, connection_id: str | None, entity_id: str | None
    ) -> tuple[str | None, str | None]:
        conn = self._connections_by_id.get(connection_id) if connection_id else None
        ent = self._entities_by_id.get(entity_id) if entity_id else None
        if conn is not None and ent is not None:
            ent_label = _format_entity_label(ent.source_entity_name)
            return (
                f"{conn.name} → {ent_label}",
                f"{conn.vendor} · {_format_entity_label(ent.canonical_entity_type)}",
            )
        if conn is not None:
            return (f"{conn.name} Sync", conn.vendor)
        if ent is not None:
            return (f"Connection Sync · {_format_entity_label(ent.source_entity_name)}", None)
        return (None, None)

    def resolve_run(self, summary: WorkflowExecutionSummary) -> ResolvedWorkflowPresentation:
        defn = _WORKFLOW_CATALOG_BY_TYPE.get(summary.workflow_type)
        base_name = (
            defn.display_name
            if defn is not None
            else _humanize_workflow_type(summary.workflow_type)
        )
        category = defn.category if defn is not None else WorkflowCategory.SYSTEM
        trigger_label = _trigger_label_for_kind(defn.trigger_kind) if defn is not None else "Event"
        wf_id = summary.workflow_id.strip()

        sync_match = _SYNC_WF_ID_RE.match(wf_id)
        if sync_match is not None:
            conn_id, ent_id, suffix = sync_match.group(1), sync_match.group(2), sync_match.group(3)
            resolved_name, resolved_target = self._resolve_sync_pair(conn_id, ent_id)
            if suffix and suffix.startswith(f"{ConnectionsIdPrefix.SYNC_RUN.value}_"):
                trigger_label = "Manual"
            elif suffix and "T" in suffix:
                trigger_label = "Scheduled"
            else:
                trigger_label = "Scheduled"
            return ResolvedWorkflowPresentation(
                display_name=resolved_name or base_name,
                category=WorkflowCategory.CONNECTION_SYNC,
                trigger_label=trigger_label,
                target_summary=resolved_target or "Connection Entity Sync",
            )

        if wf_id.startswith("stream-outage_telemetry-"):
            batch_id = wf_id.removeprefix("stream-outage_telemetry-")
            short_batch = batch_id[:10] if len(batch_id) > 10 else batch_id
            return ResolvedWorkflowPresentation(
                display_name=base_name,
                category=category,
                trigger_label="Stream",
                target_summary=f"utility.outages.realtime · Batch {short_batch}",
            )

        if wf_id.startswith("outage-esc:"):
            scope = wf_id.removeprefix("outage-esc:").strip()
            return ResolvedWorkflowPresentation(
                display_name=base_name,
                category=category,
                trigger_label="Scheduled",
                target_summary=f"Feeder {scope}" if scope else None,
            )

        if wf_id.startswith("cmd:"):
            parts = wf_id.split(":", 2)
            endpoint_slug = parts[1].strip() if len(parts) >= 2 and parts[1].strip() else "webhook"
            short_hash = parts[2][:10] if len(parts) == 3 and parts[2].strip() else ""
            return ResolvedWorkflowPresentation(
                display_name=base_name,
                category=category,
                trigger_label="Webhook",
                target_summary=f"{endpoint_slug} · Batch {short_hash}"
                if short_hash
                else endpoint_slug,
            )

        if wf_id.startswith("cmd-remote_disconnect_commands-"):
            batch_hash = wf_id.removeprefix("cmd-remote_disconnect_commands-")
            short_hash = batch_hash[:10] if len(batch_hash) > 10 else batch_hash
            return ResolvedWorkflowPresentation(
                display_name=base_name,
                category=category,
                trigger_label="Stream",
                target_summary=f"energy.commands.inbound · Batch {short_hash}",
            )

        if wf_id.startswith("mdm-extract:"):
            corr = wf_id.removeprefix("mdm-extract:").strip()
            return ResolvedWorkflowPresentation(
                display_name=base_name,
                category=category,
                trigger_label="On-Demand",
                target_summary=f"Correlation {corr}" if corr else None,
            )

        if wf_id.startswith(
            ("replay:", "wf-replay-", "wf-slice-replay-", "wf-quarantine-reprocess-")
        ):
            return ResolvedWorkflowPresentation(
                display_name=base_name,
                category=WorkflowCategory.SYSTEM,
                trigger_label="Manual (Audited)",
                target_summary=wf_id,
            )

        if summary.workflow_type == "energy.HesVendorExtractChildWorkflow":
            return ResolvedWorkflowPresentation(
                display_name="HES Vendor Slice Extraction",
                category=WorkflowCategory.BUSINESS,
                trigger_label="Child Workflow",
                target_summary=wf_id,
            )

        return ResolvedWorkflowPresentation(
            display_name=base_name,
            category=category,
            trigger_label=trigger_label,
            target_summary=None,
        )

    def resolve_schedule(self, schedule: WorkflowScheduleSummary) -> ResolvedWorkflowPresentation:
        defn = _WORKFLOW_CATALOG_BY_TYPE.get(schedule.workflow_type)
        base_name = (
            defn.display_name
            if defn is not None
            else _humanize_workflow_type(schedule.workflow_type)
        )
        category = defn.category if defn is not None else WorkflowCategory.SYSTEM
        sched_id = schedule.schedule_id.strip()

        matched_ent = self._entities_by_schedule.get(sched_id)
        if matched_ent is not None:
            resolved_name, resolved_target = self._resolve_sync_pair(
                matched_ent.connection_id, matched_ent.id
            )
            return ResolvedWorkflowPresentation(
                display_name=resolved_name or base_name,
                category=WorkflowCategory.CONNECTION_SYNC,
                trigger_label="Scheduled",
                target_summary=resolved_target,
            )

        sched_match = _SYNC_SCHED_ID_RE.match(sched_id)
        if sched_match is not None:
            resolved_name, resolved_target = self._resolve_sync_pair(
                sched_match.group(1), sched_match.group(2)
            )
            return ResolvedWorkflowPresentation(
                display_name=resolved_name or base_name,
                category=WorkflowCategory.CONNECTION_SYNC,
                trigger_label="Scheduled",
                target_summary=resolved_target,
            )

        if sched_id.startswith("sched:"):
            parts = [p for p in sched_id.split(":")[1:] if p]
            label = " → ".join(_format_entity_label(p.replace("-", "_")) for p in parts)
            return ResolvedWorkflowPresentation(
                display_name=label or base_name,
                category=category,
                trigger_label="Scheduled",
                target_summary=base_name,
            )

        return ResolvedWorkflowPresentation(
            display_name=base_name,
            category=category,
            trigger_label="Scheduled",
            target_summary=schedule.notes,
        )


class ListWorkflowCatalogUseCase:
    """Return all registered utility workflows enriched with their most recent execution status."""

    def __init__(self, *, workflow_ops: WorkflowOperationsPort) -> None:
        self._workflow_ops = workflow_ops

    async def execute(self) -> Result[tuple[WorkflowCatalogItemDto, ...], DomainError]:
        per_type_results = await asyncio.gather(
            *(
                self._workflow_ops.list_workflows(
                    workflow_type=defn.workflow_type,
                    page_size=1,
                )
                for defn in WORKFLOW_CATALOG
            )
        )
        entries: list[WorkflowCatalogItemDto] = []
        for defn, res in zip(WORKFLOW_CATALOG, per_type_results, strict=True):
            if res.is_err:
                return Result.fail(res.unwrap_err())
            page = res.unwrap()
            latest = page.items[0] if page.items else None
            entries.append(
                WorkflowCatalogItemDto(
                    workflow_type=defn.workflow_type,
                    display_name=defn.display_name,
                    category=defn.category,
                    trigger_kind=defn.trigger_kind,
                    task_queue=defn.task_queue,
                    description=defn.description,
                    latest_run_id=latest.workflow_id if latest is not None else None,
                    latest_run_status=latest.status if latest is not None else None,
                    latest_run_started_at_utc=(
                        latest.start_time_utc if latest is not None else None
                    ),
                )
            )
        return Result.ok(tuple(entries))


def workflow_types_for_category(category: WorkflowCategory) -> tuple[str, ...]:
    """Return all registered Temporal workflow types belonging to one operator category."""
    return tuple(d.workflow_type for d in WORKFLOW_CATALOG if d.category is category)


class WorkflowControlActionStatus(StrEnum):
    """Canonical result statuses returned by audited workflow/schedule control actions."""

    CANCELED = "CANCELED"
    TERMINATED = "TERMINATED"
    PAUSED = "PAUSED"
    ACTIVE = "ACTIVE"
    TRIGGERED = "TRIGGERED"


@dataclass(frozen=True)
class ListWorkflowsQuery:
    status: WorkflowExecutionStatus | None = None
    workflow_type: str | None = None
    workflow_types: tuple[str, ...] | None = None
    task_queue: str | None = None
    workflow_id_prefix: str | None = None
    page_size: int = 25
    next_page_token: str | None = None


@dataclass(frozen=True)
class GetWorkflowDetailQuery:
    workflow_id: str
    run_id: str | None = None


@dataclass(frozen=True)
class CancelWorkflowCommand:
    workflow_id: str
    reason: str
    operator: AuthenticatedOperator
    run_id: str | None = None


@dataclass(frozen=True)
class TerminateWorkflowCommand:
    workflow_id: str
    reason: str
    operator: AuthenticatedOperator
    run_id: str | None = None


@dataclass(frozen=True)
class ListSchedulesQuery:
    page_size: int = 25
    next_page_token: str | None = None


@dataclass(frozen=True)
class PauseScheduleCommand:
    schedule_id: str
    reason: str
    operator: AuthenticatedOperator


@dataclass(frozen=True)
class UnpauseScheduleCommand:
    schedule_id: str
    reason: str
    operator: AuthenticatedOperator


@dataclass(frozen=True)
class TriggerScheduleCommand:
    schedule_id: str
    operator: AuthenticatedOperator


@dataclass(frozen=True)
class AuditedWorkflowActionDto:
    status: WorkflowControlActionStatus
    resource_id: str
    audit_log_id: str


class ListWorkflowsUseCase:
    def __init__(self, *, workflow_ops: WorkflowOperationsPort) -> None:
        self._workflow_ops = workflow_ops

    async def execute(
        self, query: ListWorkflowsQuery
    ) -> Result[WorkflowExecutionPage, DomainError]:
        return await self._workflow_ops.list_workflows(
            status=query.status,
            workflow_type=query.workflow_type,
            workflow_types=query.workflow_types,
            task_queue=query.task_queue,
            workflow_id_prefix=query.workflow_id_prefix,
            page_size=query.page_size,
            next_page_token=query.next_page_token,
        )


class GetWorkflowDetailUseCase:
    def __init__(self, *, workflow_ops: WorkflowOperationsPort) -> None:
        self._workflow_ops = workflow_ops

    async def execute(
        self, query: GetWorkflowDetailQuery
    ) -> Result[WorkflowExecutionDetail, DomainError]:
        return await self._workflow_ops.get_workflow_detail(
            workflow_id=query.workflow_id,
            run_id=query.run_id,
        )


class CancelWorkflowUseCase:
    """Fail-closed NERC CIP audited workflow cancellation (validates & persists audit BEFORE Temporal)."""

    def __init__(
        self,
        *,
        workflow_ops: WorkflowOperationsPort,
        ops_store: OpsStorePort,
    ) -> None:
        self._workflow_ops = workflow_ops
        self._ops_store = ops_store

    async def execute(
        self, command: CancelWorkflowCommand
    ) -> Result[AuditedWorkflowActionDto, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        id_res = validate_audit_resource_id(
            command.workflow_id, field_name="workflow_id", code="INVALID_WORKFLOW_ID"
        )
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        run_res = validate_optional_run_id(command.run_id)
        if run_res.is_err:
            return Result.fail(run_res.unwrap_err())

        cleaned_id = id_res.unwrap()
        cleaned_run_id = run_res.unwrap()
        reason = reason_res.unwrap()
        metadata = command.operator.audit_context_metadata()
        metadata["workflow_id"] = cleaned_id
        if cleaned_run_id is not None:
            metadata["run_id"] = cleaned_run_id

        audit_entry = OperatorAuditEntry.create(
            actor_subject=command.operator.subject,
            action=PlatformAuditAction.WORKFLOW_CANCEL.value,
            resource_type="workflow",
            resource_id=cleaned_id,
            reason=reason,
            metadata=metadata,
        )
        audit_res = await self._ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            err = audit_res.unwrap_err()
            logger.error(
                "workflow_cancel_audit_failed",
                workflow_id=cleaned_id,
                error_code=err.code,
            )
            return Result.fail(err)

        cancel_res = await self._workflow_ops.cancel_workflow(
            workflow_id=cleaned_id,
            reason=reason,
            run_id=cleaned_run_id,
        )
        if cancel_res.is_err:
            err = cancel_res.unwrap_err()
            logger.error(
                "workflow_cancel_temporal_failed",
                workflow_id=cleaned_id,
                audit_log_id=audit_entry.id,
                error_code=err.code,
            )
            return Result.fail(err)

        return Result.ok(
            AuditedWorkflowActionDto(
                status=WorkflowControlActionStatus.CANCELED,
                resource_id=cleaned_id,
                audit_log_id=audit_entry.id,
            )
        )


class TerminateWorkflowUseCase:
    """Fail-closed NERC CIP audited workflow termination (validates & persists audit BEFORE Temporal)."""

    def __init__(
        self,
        *,
        workflow_ops: WorkflowOperationsPort,
        ops_store: OpsStorePort,
    ) -> None:
        self._workflow_ops = workflow_ops
        self._ops_store = ops_store

    async def execute(
        self, command: TerminateWorkflowCommand
    ) -> Result[AuditedWorkflowActionDto, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        id_res = validate_audit_resource_id(
            command.workflow_id, field_name="workflow_id", code="INVALID_WORKFLOW_ID"
        )
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())
        run_res = validate_optional_run_id(command.run_id)
        if run_res.is_err:
            return Result.fail(run_res.unwrap_err())

        cleaned_id = id_res.unwrap()
        cleaned_run_id = run_res.unwrap()
        reason = reason_res.unwrap()
        metadata = command.operator.audit_context_metadata()
        metadata["workflow_id"] = cleaned_id
        if cleaned_run_id is not None:
            metadata["run_id"] = cleaned_run_id

        audit_entry = OperatorAuditEntry.create(
            actor_subject=command.operator.subject,
            action=PlatformAuditAction.WORKFLOW_TERMINATE.value,
            resource_type="workflow",
            resource_id=cleaned_id,
            reason=reason,
            metadata=metadata,
        )
        audit_res = await self._ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            err = audit_res.unwrap_err()
            logger.error(
                "workflow_terminate_audit_failed",
                workflow_id=cleaned_id,
                error_code=err.code,
            )
            return Result.fail(err)

        term_res = await self._workflow_ops.terminate_workflow(
            workflow_id=cleaned_id,
            reason=reason,
            run_id=cleaned_run_id,
        )
        if term_res.is_err:
            err = term_res.unwrap_err()
            logger.error(
                "workflow_terminate_temporal_failed",
                workflow_id=cleaned_id,
                audit_log_id=audit_entry.id,
                error_code=err.code,
            )
            return Result.fail(err)

        return Result.ok(
            AuditedWorkflowActionDto(
                status=WorkflowControlActionStatus.TERMINATED,
                resource_id=cleaned_id,
                audit_log_id=audit_entry.id,
            )
        )


class ListSchedulesUseCase:
    def __init__(self, *, workflow_ops: WorkflowOperationsPort) -> None:
        self._workflow_ops = workflow_ops

    async def execute(self, query: ListSchedulesQuery) -> Result[WorkflowSchedulePage, DomainError]:
        return await self._workflow_ops.list_schedules(
            page_size=query.page_size,
            next_page_token=query.next_page_token,
        )


class PauseScheduleUseCase:
    def __init__(
        self,
        *,
        workflow_ops: WorkflowOperationsPort,
        ops_store: OpsStorePort,
    ) -> None:
        self._workflow_ops = workflow_ops
        self._ops_store = ops_store

    async def execute(
        self, command: PauseScheduleCommand
    ) -> Result[AuditedWorkflowActionDto, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        id_res = validate_audit_resource_id(
            command.schedule_id, field_name="schedule_id", code="INVALID_SCHEDULE_ID"
        )
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())

        cleaned_id = id_res.unwrap()
        reason = reason_res.unwrap()
        audit_entry = OperatorAuditEntry.create(
            actor_subject=command.operator.subject,
            action=PlatformAuditAction.SCHEDULE_PAUSE.value,
            resource_type="schedule",
            resource_id=cleaned_id,
            reason=reason,
            metadata=command.operator.audit_context_metadata(),
        )
        audit_res = await self._ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            err = audit_res.unwrap_err()
            logger.error(
                "schedule_pause_audit_failed",
                schedule_id=cleaned_id,
                error_code=err.code,
            )
            return Result.fail(err)

        pause_res = await self._workflow_ops.pause_schedule(
            schedule_id=cleaned_id,
            note=reason,
        )
        if pause_res.is_err:
            err = pause_res.unwrap_err()
            logger.error(
                "schedule_pause_temporal_failed",
                schedule_id=cleaned_id,
                audit_log_id=audit_entry.id,
                error_code=err.code,
            )
            return Result.fail(err)
        return Result.ok(
            AuditedWorkflowActionDto(
                status=WorkflowControlActionStatus.PAUSED,
                resource_id=cleaned_id,
                audit_log_id=audit_entry.id,
            )
        )


class UnpauseScheduleUseCase:
    def __init__(
        self,
        *,
        workflow_ops: WorkflowOperationsPort,
        ops_store: OpsStorePort,
    ) -> None:
        self._workflow_ops = workflow_ops
        self._ops_store = ops_store

    async def execute(
        self, command: UnpauseScheduleCommand
    ) -> Result[AuditedWorkflowActionDto, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        id_res = validate_audit_resource_id(
            command.schedule_id, field_name="schedule_id", code="INVALID_SCHEDULE_ID"
        )
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())

        cleaned_id = id_res.unwrap()
        reason = reason_res.unwrap()
        audit_entry = OperatorAuditEntry.create(
            actor_subject=command.operator.subject,
            action=PlatformAuditAction.SCHEDULE_UNPAUSE.value,
            resource_type="schedule",
            resource_id=cleaned_id,
            reason=reason,
            metadata=command.operator.audit_context_metadata(),
        )
        audit_res = await self._ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            err = audit_res.unwrap_err()
            logger.error(
                "schedule_unpause_audit_failed",
                schedule_id=cleaned_id,
                error_code=err.code,
            )
            return Result.fail(err)

        unpause_res = await self._workflow_ops.unpause_schedule(
            schedule_id=cleaned_id,
            note=reason,
        )
        if unpause_res.is_err:
            err = unpause_res.unwrap_err()
            logger.error(
                "schedule_unpause_temporal_failed",
                schedule_id=cleaned_id,
                audit_log_id=audit_entry.id,
                error_code=err.code,
            )
            return Result.fail(err)
        return Result.ok(
            AuditedWorkflowActionDto(
                status=WorkflowControlActionStatus.ACTIVE,
                resource_id=cleaned_id,
                audit_log_id=audit_entry.id,
            )
        )


class TriggerScheduleUseCase:
    def __init__(
        self,
        *,
        workflow_ops: WorkflowOperationsPort,
        ops_store: OpsStorePort,
    ) -> None:
        self._workflow_ops = workflow_ops
        self._ops_store = ops_store

    async def execute(
        self, command: TriggerScheduleCommand
    ) -> Result[AuditedWorkflowActionDto, DomainError]:
        id_res = validate_audit_resource_id(
            command.schedule_id, field_name="schedule_id", code="INVALID_SCHEDULE_ID"
        )
        if id_res.is_err:
            return Result.fail(id_res.unwrap_err())

        cleaned_id = id_res.unwrap()
        audit_entry = OperatorAuditEntry.create(
            actor_subject=command.operator.subject,
            action=PlatformAuditAction.SCHEDULE_TRIGGER.value,
            resource_type="schedule",
            resource_id=cleaned_id,
            reason="On-demand operator trigger from Operations Cockpit",
            metadata=command.operator.audit_context_metadata(),
        )
        audit_res = await self._ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            err = audit_res.unwrap_err()
            logger.error(
                "schedule_trigger_audit_failed",
                schedule_id=cleaned_id,
                error_code=err.code,
            )
            return Result.fail(err)

        trigger_res = await self._workflow_ops.trigger_schedule(schedule_id=cleaned_id)
        if trigger_res.is_err:
            err = trigger_res.unwrap_err()
            logger.error(
                "schedule_trigger_temporal_failed",
                schedule_id=cleaned_id,
                audit_log_id=audit_entry.id,
                error_code=err.code,
            )
            return Result.fail(err)
        return Result.ok(
            AuditedWorkflowActionDto(
                status=WorkflowControlActionStatus.TRIGGERED,
                resource_id=cleaned_id,
                audit_log_id=audit_entry.id,
            )
        )
