"""Energy WorkflowPipelineEnricherPort resolving DeviceCommandBatch and outage batch records."""

from __future__ import annotations

from collections.abc import Sequence

from audit import RawEventAudit, SqlAlchemyRawEventAuditRepository
from database import SessionProviderPort
from delivery_ledger import DeliveryLedgerEntry, SqlAlchemyDeliveryLedgerRepository
from energy.api.ops_matchers import extract_workflow_batch_records
from energy.api.ports import DataExplorerEntityKey
from energy.entities.models import (
    DeliverySourceRefType,
    DeviceCommandBatch,
)
from energy.entities.repositories import SqlAlchemyOpsReadRepository
from http_api import (
    MAX_WORKFLOW_BATCH_RECORDS,
    WorkflowPipelineBatchRecord,
    WorkflowPipelineContext,
    WorkflowPipelineEnricherPort,
    WorkflowRecordDeliveryStatus,
    extract_workflow_correlation_id,
)


async def _build_device_command_batch_context(
    *,
    ops_repo: SqlAlchemyOpsReadRepository,
    delivery_repo: SqlAlchemyDeliveryLedgerRepository,
    raw_repo: SqlAlchemyRawEventAuditRepository,
    cmd_batch: DeviceCommandBatch,
    clean_wf: str,
    fallback_corr_id: str,
) -> WorkflowPipelineContext:
    raw_event = (
        await raw_repo.get_by_id(cmd_batch.raw_event_id)
        if cmd_batch.raw_event_id
        else await raw_repo.get_by_correlation_id(fallback_corr_id)
    )
    query_keys = [cmd_batch.id, clean_wf]
    if raw_event is not None and raw_event.correlation_id:
        query_keys.append(raw_event.correlation_id)
    candidate_deliveries = await delivery_repo.find_matching_queries(tuple(query_keys), limit=100)
    deliveries = tuple(
        d
        for d in candidate_deliveries
        if d.source_ref_type == DeliverySourceRefType.DEVICE_COMMAND_BATCH
        and d.source_ref_id == cmd_batch.id
    )
    commands = await ops_repo.list_device_commands(
        batch_id=cmd_batch.id,
        limit=MAX_WORKFLOW_BATCH_RECORDS,
        offset=0,
    )
    dlv_status_by_id: dict[str, str] = {d.id: d.status.value for d in deliveries}
    missing_dlv_ids = [
        cmd.hes_delivery_ledger_id
        for cmd in commands
        if cmd.hes_delivery_ledger_id is not None
        and cmd.hes_delivery_ledger_id not in dlv_status_by_id
    ]
    if missing_dlv_ids:
        for dlv in await delivery_repo.get_by_ids(missing_dlv_ids):
            dlv_status_by_id[dlv.id] = dlv.status.value
    cmd_records = tuple(
        WorkflowPipelineBatchRecord(
            entity_key=DataExplorerEntityKey.DEVICE_COMMANDS.value,
            record_id=cmd.id,
            display_key=cmd.meter_serial,
            secondary_key=cmd.meter_serial,
            summary=(
                cmd.outcome_detail
                or (cmd.outcome_reason_code.value if cmd.outcome_reason_code else None)
            ),
            status=cmd.status.value,
            delivery_status=(
                dlv_status_by_id.get(
                    cmd.hes_delivery_ledger_id, WorkflowRecordDeliveryStatus.UNKNOWN.value
                )
                if cmd.hes_delivery_ledger_id is not None
                else (
                    WorkflowRecordDeliveryStatus.SKIPPED.value
                    if cmd.is_terminal
                    else WorkflowRecordDeliveryStatus.PENDING.value
                )
            ),
        )
        for cmd in commands
    )
    effective_corr = (
        raw_event.correlation_id
        if raw_event is not None and raw_event.correlation_id
        else fallback_corr_id
    )
    return WorkflowPipelineContext(
        correlation_id=effective_corr,
        raw_event=raw_event,
        deliveries=deliveries,
        batch_records=cmd_records,
    )


class EnergyWorkflowPipelineEnricher(WorkflowPipelineEnricherPort):
    """Enriches workflow detail with Energy DeviceCommandBatch context and outage batch records."""

    def __init__(self, *, db_provider: SessionProviderPort | None = None) -> None:
        self._db_provider = db_provider

    async def resolve_workflow_context(
        self,
        *,
        workflow_id: str,
        workflow_type: str,
        correlation_id: str | None,
    ) -> WorkflowPipelineContext | None:
        _ = workflow_type
        clean_wf = workflow_id.strip()
        if not clean_wf or self._db_provider is None:
            return None
        fallback_corr = (
            correlation_id.strip()
            if correlation_id and correlation_id.strip()
            else extract_workflow_correlation_id(clean_wf)
        )
        async with self._db_provider.read_only_snapshot_session() as session:
            ops_repo = SqlAlchemyOpsReadRepository(session)
            cmd_batch = await ops_repo.get_device_command_batch_by_workflow_id(clean_wf)
            if cmd_batch is None:
                return None
            return await _build_device_command_batch_context(
                ops_repo=ops_repo,
                delivery_repo=SqlAlchemyDeliveryLedgerRepository(session),
                raw_repo=SqlAlchemyRawEventAuditRepository(session),
                cmd_batch=cmd_batch,
                clean_wf=clean_wf,
                fallback_corr_id=fallback_corr,
            )

    def extract_batch_records(
        self,
        *,
        deliveries: Sequence[DeliveryLedgerEntry],
        raw_event: RawEventAudit | None,
        workflow_type: str,
    ) -> tuple[WorkflowPipelineBatchRecord, ...]:
        return extract_workflow_batch_records(
            deliveries=deliveries,
            raw_event=raw_event,
            workflow_type=workflow_type,
        )
