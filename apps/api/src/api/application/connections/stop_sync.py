"""Co-located CQRS command, scope enum, and use case for stopping entity syncs."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime
from enum import StrEnum

import structlog

from api.application.connections._shared import (
    append_connection_audit,
    delete_sync_schedule_idempotent,
    require_aware_now,
    store_unavailable,
    utc_now,
)
from api.application.connections.responses import StopEntitySyncResultDto
from api.ports import AuthenticatedOperator, ConnectionSyncOrchestratorPort, PlatformOpsStorePort
from audit import PlatformAuditAction
from connections import ConnectionRepositoryPort, SyncMode, SyncRunRepositoryPort
from security import scrub_string_value
from seedwork import DomainError, NotFoundError, Result

logger = structlog.get_logger(__name__)


class EntityStopScope(StrEnum):
    """Controls whether stopping an entity cancels runs only or clears its recurring schedule."""

    RUNS_ONLY = "RUNS_ONLY"
    RUNS_AND_SCHEDULE = "RUNS_AND_SCHEDULE"


@dataclass(frozen=True)
class StopEntitySyncCommand:
    connection_id: str
    entity_id: str
    scope: EntityStopScope = EntityStopScope.RUNS_AND_SCHEDULE


class StopEntitySyncUseCase:
    """Cancel active sync runs for an entity and optionally clear its recurring schedule."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        sync_run_repo: SyncRunRepositoryPort | None,
        sync_orchestrator: ConnectionSyncOrchestratorPort | None = None,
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
        cmd: StopEntitySyncCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[StopEntitySyncResultDto, DomainError]:
        if self._repo is None or self._runs is None:
            return Result.fail(store_unavailable())
        entity = await self._repo.get_entity_by_id(cmd.entity_id)
        if entity is None or entity.connection_id != cmd.connection_id:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=(
                        f"Entity '{cmd.entity_id}' was not found on connection "
                        f"'{cmd.connection_id}'."
                    ),
                    remediation_hint="Verify connection_id and entity_id.",
                )
            )

        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        active_runs = list(await self._runs.list_active_runs_by_entity(entity.id))
        audit_res = await append_connection_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.CONNECTION_SYNC_STOP,
            resource_type="connection_entity",
            resource_id=entity.id,
            reason=f"Stopped sync for entity '{entity.source_entity_name}'",
            metadata={
                "connection_id": cmd.connection_id,
                "active_run_count": str(len(active_runs)),
                "scope": cmd.scope.value,
            },
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())
        canceled_ids: list[str] = []
        for run in active_runs:
            if run.temporal_workflow_id and self._orchestrator is not None:
                cancel_res = await self._orchestrator.cancel_entity_sync(
                    workflow_id=run.temporal_workflow_id
                )
                if cancel_res.is_err:
                    cancel_err = cancel_res.unwrap_err()
                    logger.error(
                        "connection_entity_stop_workflow_cancel_failed",
                        connection_id=cmd.connection_id,
                        entity_id=entity.id,
                        sync_run_id=run.id,
                        workflow_id=run.temporal_workflow_id,
                        error_code=cancel_err.code,
                        error_message=scrub_string_value(cancel_err.message),
                    )
                    if not isinstance(cancel_err, NotFoundError):
                        return Result.fail(cancel_err)
            canceled = run.mark_canceled(
                reason=f"Stopped by operator '{operator.subject}'",
                completed_at_utc=now,
            )
            save_run_res = await self._runs.save_run(canceled)
            if save_run_res.is_err:
                return Result.fail(save_run_res.unwrap_err())
            canceled_ids.append(run.id)

        updated_entity = entity
        schedule_cleared = False
        if cmd.scope is EntityStopScope.RUNS_AND_SCHEDULE and (
            entity.sync_mode is SyncMode.SCHEDULED or entity.temporal_schedule_id is not None
        ):
            if entity.temporal_schedule_id:
                sched_res = await delete_sync_schedule_idempotent(
                    self._orchestrator,
                    connection_id=cmd.connection_id,
                    entity_id=entity.id,
                    schedule_id=entity.temporal_schedule_id,
                    failure_event="connection_entity_stop_schedule_delete_failed",
                )
                if sched_res.is_err:
                    return Result.fail(sched_res.unwrap_err())
            cleared_entity = replace(
                entity,
                sync_mode=SyncMode.MANUAL,
                schedule_interval=None,
                temporal_schedule_id=None,
                updated_at_utc=now,
            )
            save_entity_res = await self._repo.save_entity(cleared_entity)
            if save_entity_res.is_err:
                return Result.fail(save_entity_res.unwrap_err())
            updated_entity = save_entity_res.unwrap()
            schedule_cleared = True

        return Result.ok(
            StopEntitySyncResultDto(
                entity=updated_entity,
                canceled_run_ids=tuple(canceled_ids),
                schedule_cleared=schedule_cleared,
            )
        )
