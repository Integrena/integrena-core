"""Use case for deleting a connection and tearing down bound Temporal Schedules."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from api.application.connections._shared import (
    append_connection_audit,
    delete_sync_schedule_idempotent,
    require_aware_now,
    store_unavailable,
    utc_now,
)
from api.ports import AuthenticatedOperator, ConnectionSyncOrchestratorPort, PlatformOpsStorePort
from audit import PlatformAuditAction
from connections import ConnectionRepositoryPort
from seedwork import DomainError, NotFoundError, Result


class DeleteConnectionUseCase:
    """Delete a connection and tear down any bound Temporal Schedules."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        sync_orchestrator: ConnectionSyncOrchestratorPort | None = None,
        ops_store: PlatformOpsStorePort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = connection_repo
        self._orchestrator = sync_orchestrator
        self._ops_store = ops_store
        self._clock = clock

    async def execute(
        self,
        connection_id: str,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[None, DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        existing = await self._repo.get_by_id(connection_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{connection_id}' was not found.",
                    remediation_hint="Verify the connection ID.",
                )
            )
        del_now_res = require_aware_now(self._clock)
        if del_now_res.is_err:
            return Result.fail(del_now_res.unwrap_err())
        audit_res = await append_connection_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.CONNECTION_DELETE,
            resource_type="connection",
            resource_id=existing.id,
            reason=f"Deleted connection '{existing.name}' ({existing.slug})",
            now=del_now_res.unwrap(),
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        entities = await self._repo.list_entities(existing.id)
        for ent in entities:
            if ent.temporal_schedule_id:
                sched_res = await delete_sync_schedule_idempotent(
                    self._orchestrator,
                    connection_id=existing.id,
                    entity_id=ent.id,
                    schedule_id=ent.temporal_schedule_id,
                    failure_event="connection_delete_schedule_cleanup_failed",
                )
                if sched_res.is_err:
                    return Result.fail(sched_res.unwrap_err())
        del_res = await self._repo.delete_connection(existing.id)
        if del_res.is_err:
            return Result.fail(del_res.unwrap_err())
        return Result.ok(None)
