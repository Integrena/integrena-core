"""Application use cases for Dry-Run Replay Preview Diff and Audited 4-Stage Pipeline Replay."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

import structlog

from api.ports import PlatformOpsStorePort
from audit import (
    OperatorAuditEntry,
    PlatformAuditAction,
)
from replay import (
    REPLAY_ID_PREFIX,
    ExecuteReplayCommandDTO,
    ReplayCoordinatorPort,
    ReplayExecutionResultDTO,
    ReplayPreviewRequestDTO,
    ReplayPreviewResponseDTO,
    ReplayStage,
    ReplayStatus,
    ReplayTargetType,
)
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    Result,
    TransientError,
    ValidationError,
    generate_id,
)

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class ExecuteReplayCommand:
    """Co-located CQRS command for audited 4-stage pipeline replay."""

    target_id: str
    target_stage: ReplayStage
    actor: str
    reason: str
    target_type: ReplayTargetType = ReplayTargetType.BATCH
    idempotency_key: str | None = None
    payload_override: JsonDict | None = None
    original_trace_id: str | None = None
    correlation_id: str | None = None
    audit_metadata: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class AuditedReplayOutcomeDto:
    """Pipeline replay execution outcome paired with its immutable operator audit_log ID."""

    replay: ReplayExecutionResultDTO
    audit_log_id: str


class PreviewReplayUseCase:
    """Read-only Dry-Run Preview Diff across Bronze, Quarantine, or Silver stages."""

    def __init__(self, *, replay_coordinator: ReplayCoordinatorPort | None) -> None:
        self._replay_coordinator = replay_coordinator

    async def execute(
        self, request: ReplayPreviewRequestDTO
    ) -> Result[ReplayPreviewResponseDTO, DomainError]:
        if self._replay_coordinator is None:
            return Result.fail(
                TransientError(
                    code="REPLAY_UNAVAILABLE",
                    message="Replay coordinator is not configured on ApiRuntime.",
                    remediation_hint="Wire UniversalReplayCoordinator on ApiRuntime at startup.",
                )
            )
        return await self._replay_coordinator.preview(request)


class ExecuteReplayUseCase:
    """Executes an audited 4-stage pipeline replay with fail-closed audit intent persisted first."""

    def __init__(
        self,
        *,
        ops_store: PlatformOpsStorePort,
        replay_coordinator: ReplayCoordinatorPort | None,
    ) -> None:
        self._ops_store = ops_store
        self._replay_coordinator = replay_coordinator

    async def execute(
        self, command: ExecuteReplayCommand
    ) -> Result[AuditedReplayOutcomeDto, DomainError]:
        if not command.reason.strip():
            return Result.fail(
                ValidationError(
                    code="VALIDATION_ERROR",
                    message="A non-empty audit reason is required to execute a pipeline replay.",
                    remediation_hint="Supply an incident ticket or justification in 'reason'.",
                )
            )
        if self._replay_coordinator is None:
            return Result.fail(
                TransientError(
                    code="REPLAY_UNAVAILABLE",
                    message="Replay coordinator is not configured on ApiRuntime.",
                    remediation_hint="Wire UniversalReplayCoordinator on ApiRuntime at startup.",
                )
            )
        idem_key = (
            command.idempotency_key.strip()
            if command.idempotency_key and command.idempotency_key.strip()
            else f"replay:{command.target_stage.value}:{command.target_id}:{generate_id(REPLAY_ID_PREFIX)}"
        )

        # Persist immutable NERC CIP audit intent BEFORE triggering downstream replay side effect.
        meta = dict(command.audit_metadata)
        meta["target_stage"] = command.target_stage.value
        meta["idempotency_key"] = idem_key
        audit_entry = OperatorAuditEntry.create(
            actor_subject=command.actor,
            action=PlatformAuditAction.REPLAY_EXECUTE.value,
            resource_type=command.target_type.value.lower(),
            resource_id=command.target_id,
            reason=command.reason.strip(),
            metadata=meta,
        )
        audit_res = await self._ops_store.append_audit_log(audit_entry)
        if audit_res.is_err:
            logger.error(
                "replay_audit_persist_failed",
                target_id=command.target_id,
                stage=command.target_stage.value,
                actor_subject=command.actor,
            )
            return Result.fail(audit_res.unwrap_err())

        exec_res = await self._replay_coordinator.execute(
            ExecuteReplayCommandDTO(
                target_id=command.target_id,
                target_stage=command.target_stage,
                target_type=command.target_type,
                actor=command.actor,
                reason=command.reason.strip(),
                idempotency_key=idem_key,
                payload_override=command.payload_override,
                original_trace_id=command.original_trace_id,
                correlation_id=command.correlation_id,
            )
        )
        if exec_res.is_err:
            err = exec_res.unwrap_err()
            logger.error(
                "replay_failed",
                target_id=command.target_id,
                stage=command.target_stage.value,
                audit_log_id=audit_entry.id,
                actor_subject=command.actor,
                error_code=err.code,
            )
            return Result.fail(err)
        replay_outcome = exec_res.unwrap()

        if replay_outcome.was_idempotency_hit and replay_outcome.status is ReplayStatus.FAILED:
            return Result.fail(
                ConflictError(
                    code="REPLAY_PREVIOUSLY_FAILED",
                    message=(
                        f"Prior replay '{replay_outcome.replay_id}' for idempotency key "
                        f"'{idem_key}' ended in FAILED status."
                    ),
                    remediation_hint="Generate a fresh idempotency key to re-attempt this replay.",
                )
            )

        logger.info(
            "replay_executed",
            target_id=command.target_id,
            stage=command.target_stage.value,
            replay_id=replay_outcome.replay_id,
            audit_log_id=audit_entry.id,
            was_idempotency_hit=replay_outcome.was_idempotency_hit,
            actor_subject=command.actor,
        )
        return Result.ok(
            AuditedReplayOutcomeDto(
                replay=replay_outcome,
                audit_log_id=audit_entry.id,
            )
        )
