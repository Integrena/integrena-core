"""Co-located CQRS command and use case for removing a configured connection entity."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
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


@dataclass(frozen=True)
class RemoveConnectionEntityCommand:
    connection_id: str
    entity_id: str


class RemoveConnectionEntityUseCase:
    """Remove a configured entity from a connection while preserving synced canonical data."""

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
        cmd: RemoveConnectionEntityCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[None, DomainError]:
        if self._repo is None:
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
        rm_now_res = require_aware_now(self._clock)
        if rm_now_res.is_err:
            return Result.fail(rm_now_res.unwrap_err())
        audit_res = await append_connection_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.CONNECTION_ENTITY_REMOVE,
            resource_type="connection_entity",
            resource_id=entity.id,
            reason=f"Removed entity '{entity.source_entity_name}' from connection '{cmd.connection_id}'",
            metadata={
                "connection_id": cmd.connection_id,
                "source_entity_name": entity.source_entity_name,
            },
            now=rm_now_res.unwrap(),
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        if entity.temporal_schedule_id:
            sched_res = await delete_sync_schedule_idempotent(
                self._orchestrator,
                connection_id=cmd.connection_id,
                entity_id=entity.id,
                schedule_id=entity.temporal_schedule_id,
                failure_event="connection_entity_remove_schedule_cleanup_failed",
            )
            if sched_res.is_err:
                return Result.fail(sched_res.unwrap_err())

        del_res = await self._repo.delete_entity(entity.id)
        if del_res.is_err:
            return Result.fail(del_res.unwrap_err())
        return Result.ok(None)
