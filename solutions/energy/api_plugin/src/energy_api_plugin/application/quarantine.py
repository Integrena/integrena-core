"""Application use cases for Batch Quarantine Workbench inspection and Stage 2 Reprocessing."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

import structlog

from audit import OperatorAuditEntry
from energy_api_plugin.ports import (
    EnergyOpsStorePort,
    EnergyTemporalOpsPort,
    QuarantinePageResultDto,
    QuarantineQueryPort,
)
from energy_canonical import EnergyAuditAction
from http_api import PlatformOpsStorePort
from seedwork import DomainError, NotFoundError, Result, TransientError, ValidationError

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class QueryBatchQuarantineQuery:
    """Co-located query DTO for paginated Quarantine Workbench inspection."""

    batch_id: str
    reason_code: str | None = None
    limit: int = 50
    offset: int = 0


@dataclass(frozen=True)
class ReprocessQuarantineCommand:
    """Co-located CQRS command for audited Stage 2 Quarantine Reprocessing."""

    batch_id: str
    actor_subject: str
    reason: str
    audit_metadata: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class ReprocessQuarantineResultDto:
    """Outcome of triggering an audited Quarantine Reprocess workflow."""

    batch_id: str
    quarantine_uri: str
    reprocess_workflow_id: str
    audit_log_id: str


class QueryBatchQuarantineUseCase:
    """Loads paginated Quarantine Workbench rows for a batch with remediation hints."""

    def __init__(
        self,
        *,
        ops_store: EnergyOpsStorePort,
        quarantine_query: QuarantineQueryPort | None,
    ) -> None:
        self._ops_store = ops_store
        self._quarantine_query = quarantine_query

    async def execute(
        self, query: QueryBatchQuarantineQuery
    ) -> Result[QuarantinePageResultDto, DomainError]:
        batch = await self._ops_store.get_batch_by_id(query.batch_id)
        if batch is None:
            return Result.fail(
                NotFoundError(
                    code="BATCH_MANIFEST_NOT_FOUND",
                    message=f"Batch '{query.batch_id}' was not found.",
                    remediation_hint="Verify batch_id from GET /api/v1/batches.",
                )
            )
        if not batch.quarantine_uri:
            return Result.ok(QuarantinePageResultDto(batch_id=batch.id, total_count=0, rows=()))
        if self._quarantine_query is None:
            return Result.fail(
                TransientError(
                    code="QUARANTINE_QUERY_UNAVAILABLE",
                    message="Quarantine query adapter is not configured on EnergyApiState.",
                    remediation_hint="Attach ParquetQuarantineQueryAdapter to EnergyApiState.",
                )
            )
        return await self._quarantine_query.query_quarantine_rows(
            batch_id=batch.id,
            quarantine_uri=batch.quarantine_uri,
            reason_code=query.reason_code,
            limit=query.limit,
            offset=query.offset,
        )


class TriggerQuarantineReprocessUseCase:
    """Triggers an audited Stage 2 Quarantine Reprocessing workflow (fail-closed audit intent first)."""

    def __init__(
        self,
        *,
        ops_store: EnergyOpsStorePort,
        platform_ops_store: PlatformOpsStorePort,
        temporal_ops: EnergyTemporalOpsPort | None,
    ) -> None:
        self._ops_store = ops_store
        self._platform_ops_store = platform_ops_store
        self._temporal_ops = temporal_ops

    async def execute(
        self, cmd: ReprocessQuarantineCommand
    ) -> Result[ReprocessQuarantineResultDto, DomainError]:
        if not cmd.reason.strip():
            return Result.fail(
                ValidationError(
                    code="VALIDATION_ERROR",
                    message="A non-empty audit reason is required to reprocess quarantine rows.",
                    remediation_hint="Supply an incident ticket or explanation in 'reason'.",
                )
            )
        if self._temporal_ops is None:
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal operations adapter is not configured.",
                    remediation_hint="Configure EnergyTemporalOpsPort to reprocess quarantine.",
                )
            )
        batch = await self._ops_store.get_batch_by_id(cmd.batch_id)
        if batch is None:
            return Result.fail(
                NotFoundError(
                    code="BATCH_MANIFEST_NOT_FOUND",
                    message=f"Batch '{cmd.batch_id}' was not found.",
                    remediation_hint="Verify batch_id before triggering quarantine reprocess.",
                )
            )
        if not batch.quarantine_uri:
            return Result.fail(
                ValidationError(
                    code="NO_QUARANTINE_ARTIFACT",
                    message=f"Batch '{batch.id}' has zero quarantined rows to reprocess.",
                    remediation_hint="Select a batch with quarantined_row_count > 0.",
                )
            )

        meta = dict(cmd.audit_metadata)
        meta["quarantine_uri"] = batch.quarantine_uri
        meta["hes_vendor"] = batch.hes_vendor
        audit_entry = OperatorAuditEntry.create(
            actor_subject=cmd.actor_subject,
            action=EnergyAuditAction.QUARANTINE_REPROCESS.value,
            resource_type="quarantine_batch",
            resource_id=batch.id,
            reason=cmd.reason.strip(),
            metadata=meta,
        )
        audit_res = await self._platform_ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            logger.error(
                "quarantine_reprocess_audit_persist_failed",
                batch_id=batch.id,
                actor_subject=cmd.actor_subject,
            )
            return Result.fail(audit_res.unwrap_err())

        trigger_res = await self._temporal_ops.trigger_quarantine_reprocess(
            batch_id=batch.id,
            quarantine_uri=batch.quarantine_uri,
            actor_subject=cmd.actor_subject,
            reason=cmd.reason.strip(),
        )
        if trigger_res.is_err:
            err = trigger_res.unwrap_err()
            logger.error(
                "quarantine_reprocess_temporal_trigger_failed",
                batch_id=batch.id,
                audit_log_id=audit_entry.id,
                error_code=err.code,
            )
            return Result.fail(err)
        wf_id = trigger_res.unwrap()
        logger.info(
            "quarantine_reprocess_triggered",
            batch_id=batch.id,
            reprocess_workflow_id=wf_id,
            audit_log_id=audit_entry.id,
            actor_subject=cmd.actor_subject,
        )

        return Result.ok(
            ReprocessQuarantineResultDto(
                batch_id=batch.id,
                quarantine_uri=batch.quarantine_uri,
                reprocess_workflow_id=wf_id,
                audit_log_id=audit_entry.id,
            )
        )
