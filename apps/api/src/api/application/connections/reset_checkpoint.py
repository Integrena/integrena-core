"""Co-located CQRS command and use case for resetting an entity incremental checkpoint."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime

from api.application._validation import validate_operator_reason
from api.application.connections._shared import (
    append_connection_audit,
    require_aware_now,
    store_unavailable,
    utc_now,
)
from api.ports import AuthenticatedOperator, OpsStorePort
from audit import PlatformAuditAction
from connections import ConnectionEntityConfig, ConnectionRepositoryPort
from seedwork import DomainError, NotFoundError, Result


@dataclass(frozen=True)
class ResetEntityCheckpointCommand:
    connection_id: str
    entity_id: str
    reason: str


class ResetEntityCheckpointUseCase:
    """Reset the incremental sync cursor so the next run performs a full resync."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        ops_store: OpsStorePort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = connection_repo
        self._ops_store = ops_store
        self._clock = clock

    async def execute(
        self,
        cmd: ResetEntityCheckpointCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[ConnectionEntityConfig, DomainError]:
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
        reason_res = validate_operator_reason(cmd.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        reason = reason_res.unwrap()
        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        audit_res = await append_connection_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.CONNECTION_CHECKPOINT_RESET,
            resource_type="connection_entity",
            resource_id=entity.id,
            reason=reason,
            metadata={"connection_id": cmd.connection_id},
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        reset_entity = replace(entity, checkpoint_cursor=None, updated_at_utc=now)
        save_res = await self._repo.save_entity(reset_entity)
        if save_res.is_err:
            return Result.fail(save_res.unwrap_err())
        return Result.ok(save_res.unwrap())
