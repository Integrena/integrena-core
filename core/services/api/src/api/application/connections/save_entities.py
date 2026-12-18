"""Co-located CQRS command and use case for saving connection entities and schedules."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime

import structlog

from api.application.connections._shared import (
    append_connection_audit,
    delete_sync_schedule_idempotent,
    require_aware_now,
    schedule_id_for,
    store_unavailable,
    utc_now,
)
from api.ports import AuthenticatedOperator, ConnectionSyncOrchestratorPort, PlatformOpsStorePort
from audit import PlatformAuditAction
from connections import (
    ConnectionEntityConfig,
    ConnectionRepositoryPort,
    SyncFromWindow,
    SyncMode,
    SyncStrategy,
)
from security import scrub_string_value
from seedwork import DomainError, JsonDict, NotFoundError, Result, ValidationError

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class UpsertConnectionEntityInput:
    source_entity_name: str
    canonical_entity_type: str | None = None
    is_enabled: bool = True
    sync_mode: SyncMode = SyncMode.MANUAL
    sync_strategy: SyncStrategy | None = None
    sync_from: SyncFromWindow | None = None
    sync_from_at_utc: datetime | None = None
    schedule_interval: str | None = None
    schema_json: JsonDict | None = None


@dataclass(frozen=True)
class SaveConnectionEntitiesCommand:
    connection_id: str
    entities: tuple[UpsertConnectionEntityInput, ...]


class SaveConnectionEntitiesUseCase:
    """Persist selected entities & reconcile Temporal Schedules for SCHEDULED sync policies."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        sync_orchestrator: ConnectionSyncOrchestratorPort | None = None,
        ops_store: PlatformOpsStorePort | None = None,
        supported_entity_types: frozenset[str] = frozenset(),
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = connection_repo
        self._orchestrator = sync_orchestrator
        self._ops_store = ops_store
        self._supported_entity_types = frozenset(
            t.strip().upper() for t in supported_entity_types if t.strip()
        )
        self._clock = clock

    async def execute(
        self,
        cmd: SaveConnectionEntitiesCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[tuple[ConnectionEntityConfig, ...], DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        conn = await self._repo.get_by_id(cmd.connection_id)
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{cmd.connection_id}' was not found.",
                    remediation_hint="Verify the connection ID.",
                )
            )
        now_res = require_aware_now(self._clock)
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now = now_res.unwrap()
        existing_by_name = {
            e.source_entity_name.lower(): e for e in await self._repo.list_entities(conn.id)
        }

        # Phase 1: Validate ALL entity configurations BEFORE mutating DB or Temporal Schedules.
        validated_candidates: list[ConnectionEntityConfig] = []
        for item in cmd.entities:
            resolved_type: str | None = None
            if isinstance(item.canonical_entity_type, str) and item.canonical_entity_type.strip():
                candidate_norm = item.canonical_entity_type.strip().upper()
                if candidate_norm in self._supported_entity_types:
                    resolved_type = candidate_norm
            if resolved_type is None:
                return Result.fail(
                    ValidationError(
                        code="UNSUPPORTED_ENTITY",
                        message=(
                            f"Entity '{item.source_entity_name}' does not have a supported "
                            "canonical entity mapping."
                        ),
                        remediation_hint=(
                            "Select only entities mapped to a canonical entity type registered by "
                            "an enabled solution plugin."
                        ),
                    )
                )
            prior = existing_by_name.get(item.source_entity_name.strip().lower())
            if prior is None:
                candidate_res = ConnectionEntityConfig.create(
                    connection_id=conn.id,
                    source_entity_name=item.source_entity_name,
                    canonical_entity_type=resolved_type,
                    is_enabled=item.is_enabled,
                    sync_mode=item.sync_mode,
                    sync_strategy=item.sync_strategy or SyncStrategy.INCREMENTAL,
                    sync_from=item.sync_from or SyncFromWindow.ALL,
                    sync_from_at_utc=item.sync_from_at_utc,
                    schedule_interval=item.schedule_interval,
                    schema_json=item.schema_json,
                    now_utc=now,
                )
            else:
                candidate_res = prior.with_policy(
                    canonical_entity_type=resolved_type,
                    is_enabled=item.is_enabled,
                    sync_mode=item.sync_mode,
                    sync_strategy=item.sync_strategy,
                    sync_from=item.sync_from,
                    sync_from_at_utc=item.sync_from_at_utc,
                    schedule_interval=item.schedule_interval,
                    schema_json=item.schema_json,
                    now_utc=now,
                )
            if candidate_res.is_err:
                return Result.fail(candidate_res.unwrap_err())
            validated_candidates.append(candidate_res.unwrap())

        audit_res = await append_connection_audit(
            self._ops_store,
            operator=operator,
            action=PlatformAuditAction.CONNECTION_ENTITY_UPDATE,
            resource_type="connection",
            resource_id=conn.id,
            reason=f"Configured {len(validated_candidates)} sync entity(ies) on '{conn.name}'",
            metadata={"entity_names": ",".join(e.source_entity_name for e in validated_candidates)},
            now=now,
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        # Phase 2: Persist ALL entities in PostgreSQL first so Temporal Schedules never orphan.
        persisted_entities: list[ConnectionEntityConfig] = []
        for candidate in validated_candidates:
            upsert_res = await self._repo.save_entity(candidate)
            if upsert_res.is_err:
                return Result.fail(upsert_res.unwrap_err())
            persisted_entities.append(upsert_res.unwrap())

        # Phase 3: Reconcile Temporal Schedules for persisted entities and record schedule_id.
        for persisted in persisted_entities:
            schedule_id = persisted.temporal_schedule_id
            if (
                persisted.is_enabled
                and persisted.sync_mode is SyncMode.SCHEDULED
                and persisted.schedule_interval is not None
            ):
                desired_sched_id = schedule_id or schedule_id_for(conn.id, persisted.id)
                persisted_sched_id = desired_sched_id
                if self._orchestrator is not None:
                    sched_res = await self._orchestrator.upsert_sync_schedule(
                        schedule_id=desired_sched_id,
                        connection_id=conn.id,
                        connection_entity_id=persisted.id,
                        schedule_interval=persisted.schedule_interval,
                    )
                    if sched_res.is_err:
                        sched_err = sched_res.unwrap_err()
                        logger.error(
                            "connection_entity_schedule_upsert_failed",
                            connection_id=conn.id,
                            entity_id=persisted.id,
                            schedule_id=desired_sched_id,
                            error_code=sched_err.code,
                            error_message=scrub_string_value(sched_err.message),
                        )
                        return Result.fail(sched_err)
                    persisted_sched_id = sched_res.unwrap()
                if persisted.temporal_schedule_id != persisted_sched_id:
                    bound_res = await self._repo.save_entity(
                        replace(persisted, temporal_schedule_id=persisted_sched_id)
                    )
                    if bound_res.is_err:
                        return Result.fail(bound_res.unwrap_err())
            elif schedule_id is not None:
                del_sched_res = await delete_sync_schedule_idempotent(
                    self._orchestrator,
                    connection_id=conn.id,
                    entity_id=persisted.id,
                    schedule_id=schedule_id,
                    failure_event="connection_entity_schedule_delete_failed",
                )
                if del_sched_res.is_err:
                    return Result.fail(del_sched_res.unwrap_err())
                cleared_res = await self._repo.save_entity(
                    replace(persisted, temporal_schedule_id=None)
                )
                if cleared_res.is_err:
                    return Result.fail(cleared_res.unwrap_err())

        return Result.ok(tuple(await self._repo.list_entities(conn.id)))
