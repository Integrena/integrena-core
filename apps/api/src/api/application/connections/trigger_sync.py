"""Co-located CQRS command and use case for triggering on-demand entity syncs."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime

import structlog

from api.application.connections._shared import (
    append_connection_audit,
    require_aware_now,
    store_unavailable,
    utc_now,
)
from api.ports import AuthenticatedOperator, ConnectionSyncOrchestratorPort, PlatformOpsStorePort
from audit import PlatformAuditAction
from connections import (
    ConnectionRepositoryPort,
    ConnectionsIdPrefix,
    SyncRun,
    SyncRunRepositoryPort,
    SyncStrategy,
    SyncTriggerType,
)
from security import scrub_string_value
from seedwork import DomainError, NotFoundError, Result, TransientError, generate_id

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class TriggerEntitySyncCommand:
    connection_id: str
    entity_id: str
    sync_strategy: SyncStrategy | None = None


class TriggerEntitySyncUseCase:
    """Queue an on-demand SyncRun and launch the configured connection entity sync workflow."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        sync_run_repo: SyncRunRepositoryPort | None,
        sync_orchestrator: ConnectionSyncOrchestratorPort | None,
        ops_store: PlatformOpsStorePort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = connection_repo
        self._runs = sync_run_repo
        self._orchestrator = sync_orchestrator
        self._ops_store = ops_store
        self._clock = clock

    async def execute(
        self,
        cmd: TriggerEntitySyncCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[SyncRun, DomainError]:
        if self._repo is None or self._runs is None:
            return Result.fail(store_unavailable())
        if self._orchestrator is None:
            return Result.fail(
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Master Data Sync orchestrator is not configured on this runtime.",
                    remediation_hint="Wire ConnectionSyncOrchestratorPort on ApiRuntime.",
                )
            )
        conn = await self._repo.get_by_id(cmd.connection_id)
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{cmd.connection_id}' was not found.",
                    remediation_hint="Verify the connection ID.",
                )
            )
        entity = await self._repo.get_entity_by_id(cmd.entity_id)
        if entity is None or entity.connection_id != conn.id:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=f"Entity '{cmd.entity_id}' was not found on connection '{conn.id}'.",
                    remediation_hint="Select a valid configured entity before syncing.",
                )
            )

        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        effective_strategy = cmd.sync_strategy or entity.sync_strategy
        correlation_id = f"sync:{conn.slug}:{generate_id(ConnectionsIdPrefix.SYNC_RUN)}"
        run = SyncRun.queued(
            connection_entity_id=entity.id,
            trigger_type=SyncTriggerType.MANUAL,
            sync_strategy=effective_strategy,
            correlation_id=correlation_id,
            now_utc=now,
        )
        audit_res = await append_connection_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.CONNECTION_SYNC_TRIGGER,
            resource_type="connection_entity",
            resource_id=entity.id,
            reason=f"Triggered manual sync of '{entity.source_entity_name}' on '{conn.name}'",
            metadata={
                "connection_id": conn.id,
                "sync_run_id": run.id,
                "correlation_id": correlation_id,
            },
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        save_res = await self._runs.save_run(run)
        if save_res.is_err:
            return Result.fail(save_res.unwrap_err())
        saved_run = save_res.unwrap()

        wf_res = await self._orchestrator.trigger_connection_entity_sync(
            connection_id=conn.id,
            connection_entity_id=entity.id,
            trigger_type=SyncTriggerType.MANUAL.value,
            correlation_id=correlation_id,
            sync_run_id=saved_run.id,
            sync_strategy=effective_strategy.value,
        )
        if wf_res.is_err:
            err = wf_res.unwrap_err()
            fail_now_res = require_aware_now(self._clock)
            fail_now = fail_now_res.unwrap() if fail_now_res.is_ok else now
            failed = saved_run.mark_failed(
                error_detail=f"{err.code}: {scrub_string_value(err.message)}",
                completed_at_utc=fail_now,
            )
            fail_save = await self._runs.save_run(failed)
            if fail_save.is_err:
                fail_err = fail_save.unwrap_err()
                logger.error(
                    "connection_sync_run_failure_status_persist_failed",
                    connection_id=conn.id,
                    entity_id=entity.id,
                    sync_run_id=saved_run.id,
                    error_code=fail_err.code,
                    error_message=scrub_string_value(fail_err.message),
                )
            return Result.fail(err)

        updated_run = replace(saved_run, temporal_workflow_id=wf_res.unwrap())
        final_save = await self._runs.save_run(updated_run)
        if final_save.is_err:
            save_err = final_save.unwrap_err()
            logger.error(
                "connection_sync_run_workflow_id_persist_failed",
                connection_id=conn.id,
                entity_id=entity.id,
                sync_run_id=saved_run.id,
                workflow_id=updated_run.temporal_workflow_id,
                error_code=save_err.code,
                error_message=scrub_string_value(save_err.message),
            )
            return Result.fail(save_err)
        return Result.ok(final_save.unwrap())
