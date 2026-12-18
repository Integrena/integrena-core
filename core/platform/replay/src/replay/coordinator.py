"""Idempotent, reason-audited 4-Stage Pipeline Replay Coordinator."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime

import structlog

from replay.domain.dtos import (
    ExecuteReplayCommandDTO,
    ReplayAuditRecord,
    ReplayExecutionResultDTO,
    ReplayPreviewRequestDTO,
    ReplayPreviewResponseDTO,
)
from replay.domain.enums import ReplayStage, ReplayStatus
from replay.ports import (
    ReplayCoordinatorPort,
    ReplayLedgerRepositoryPort,
    StageReplayProcessorPort,
)
from seedwork import (
    ConflictError,
    DomainError,
    ErrorCategory,
    Result,
    ValidationError,
    generate_id,
)

logger = structlog.get_logger(__name__)

REPLAY_ID_PREFIX = "ig_rpl"
_TRACE_ID_PREFIX = "ig_trc"


def _compute_replay_payload_sha256(command: ExecuteReplayCommandDTO) -> str:
    canonical = json.dumps(
        {
            "target_type": command.target_type.value,
            "target_id": command.target_id,
            "target_stage": command.target_stage.value,
            "payload_override": command.payload_override,
        },
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class UniversalReplayCoordinator(ReplayCoordinatorPort):
    """Orchestrates dry-run previews and idempotent, audited 4-stage pipeline replays."""

    def __init__(self, ledger_repo: ReplayLedgerRepositoryPort) -> None:
        self._ledger_repo = ledger_repo
        self._processors: dict[ReplayStage, StageReplayProcessorPort] = {}

    def register_processor(self, processor: StageReplayProcessorPort) -> None:
        if processor.stage in self._processors:
            raise ValueError(
                f"Duplicate replay processor registration for stage '{processor.stage.value}'."
            )
        self._processors[processor.stage] = processor
        logger.info("replay_processor_registered", stage=processor.stage.value)

    async def preview(
        self,
        request: ReplayPreviewRequestDTO,
    ) -> Result[ReplayPreviewResponseDTO, DomainError]:
        processor = self._processors.get(request.target_stage)
        if processor is None:
            logger.error("replay_preview_stage_unsupported", stage=request.target_stage.value)
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_REPLAY_STAGE",
                    message=f"No replay processor registered for stage '{request.target_stage.value}'.",
                    remediation_hint="Register a StageReplayProcessorPort for this stage at startup.",
                )
            )
        logger.info(
            "replay_preview_calculating",
            target_id=request.target_id,
            target_type=request.target_type.value,
            stage=request.target_stage.value,
        )
        return await processor.preview_replay(
            target_id=request.target_id,
            modified_payload=request.modified_payload,
        )

    async def execute(
        self,
        command: ExecuteReplayCommandDTO,
    ) -> Result[ReplayExecutionResultDTO, DomainError]:
        if not command.reason.strip():
            return Result.fail(
                ValidationError(
                    code="MISSING_REPLAY_REASON",
                    message="Replay reason must be non-empty for regulatory audit compliance.",
                    remediation_hint="Supply a concise operator justification before initiating a replay.",
                )
            )
        if not command.idempotency_key.strip():
            return Result.fail(
                ValidationError(
                    code="MISSING_REPLAY_IDEMPOTENCY_KEY",
                    message="Replay idempotency_key must be non-empty.",
                    remediation_hint="Provide a unique non-blank idempotency key per replay intent.",
                )
            )
        if not command.target_id.strip() or not command.actor.strip():
            return Result.fail(
                ValidationError(
                    code="INVALID_REPLAY_AUDIT_CONTEXT",
                    message="Replay target_id and actor must be non-empty.",
                    remediation_hint="Specify a valid target_id and authenticated actor subject.",
                )
            )
        processor = self._processors.get(command.target_stage)
        if processor is None:
            logger.error("replay_execute_stage_unsupported", stage=command.target_stage.value)
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_REPLAY_STAGE",
                    message=f"No replay processor registered for stage '{command.target_stage.value}'.",
                    remediation_hint="Register a StageReplayProcessorPort for this stage at startup.",
                )
            )

        payload_sha256 = _compute_replay_payload_sha256(command)
        existing = await self._ledger_repo.get_by_idempotency_key(command.idempotency_key)
        if existing is not None:
            if existing.payload_sha256 != payload_sha256:
                logger.error(
                    "replay_idempotency_conflict",
                    idempotency_key=command.idempotency_key,
                    existing_replay_id=existing.id,
                )
                return Result.fail(
                    ConflictError(
                        code="REPLAY_IDEMPOTENCY_CONFLICT",
                        message=(
                            f"Idempotency key '{command.idempotency_key}' was already used with "
                            "a different target or payload override."
                        ),
                        remediation_hint="Generate a fresh idempotency key for a modified replay request.",
                    )
                )
            logger.info(
                "replay_idempotency_hit",
                idempotency_key=command.idempotency_key,
                replay_id=existing.id,
            )
            return Result.ok(
                ReplayExecutionResultDTO(
                    replay_id=existing.id,
                    target_id=existing.target_id,
                    target_type=existing.target_type,
                    trace_id=existing.trace_id,
                    target_stage=existing.target_stage,
                    status=existing.status,
                    initiated_at_utc=existing.created_at,
                    was_idempotency_hit=True,
                )
            )

        replay_id = generate_id(REPLAY_ID_PREFIX)
        trace_id = generate_id(_TRACE_ID_PREFIX)
        parent_trace_id = command.original_trace_id or f"parent_{command.target_id}"
        initiated_at = datetime.now(UTC)

        create_res = await self._ledger_repo.create_record(
            ReplayAuditRecord(
                id=replay_id,
                idempotency_key=command.idempotency_key,
                target_type=command.target_type,
                target_id=command.target_id,
                target_stage=command.target_stage,
                trace_id=trace_id,
                parent_trace_id=parent_trace_id,
                original_trace_id=command.original_trace_id,
                correlation_id=command.correlation_id,
                actor=command.actor,
                reason=command.reason.strip(),
                payload_sha256=payload_sha256,
                payload_override=command.payload_override,
                affected_records=0,
                status=ReplayStatus.INITIATED,
                created_at=initiated_at,
            )
        )
        if create_res.is_err:
            create_err = create_res.unwrap_err()
            if create_err.category is not ErrorCategory.CONFLICT:
                return Result.fail(create_err)
            winner = await self._ledger_repo.get_by_idempotency_key(command.idempotency_key)
            if winner is not None:
                if winner.payload_sha256 != payload_sha256:
                    logger.error(
                        "replay_idempotency_conflict",
                        idempotency_key=command.idempotency_key,
                        existing_replay_id=winner.id,
                    )
                    return Result.fail(
                        ConflictError(
                            code="REPLAY_IDEMPOTENCY_CONFLICT",
                            message=(
                                f"Idempotency key '{command.idempotency_key}' was already used "
                                "with a different target or payload override."
                            ),
                            remediation_hint="Generate a fresh idempotency key for a modified replay request.",
                        )
                    )
                return Result.ok(
                    ReplayExecutionResultDTO(
                        replay_id=winner.id,
                        target_id=winner.target_id,
                        target_type=winner.target_type,
                        trace_id=winner.trace_id,
                        target_stage=winner.target_stage,
                        status=winner.status,
                        initiated_at_utc=winner.created_at,
                        was_idempotency_hit=True,
                    )
                )
            return Result.fail(create_err)

        logger.info(
            "replay_execution_initiated",
            replay_id=replay_id,
            target_id=command.target_id,
            target_type=command.target_type.value,
            stage=command.target_stage.value,
            actor=command.actor,
            trace_id=trace_id,
            idempotency_key=command.idempotency_key,
        )

        replay_res = await processor.replay_stage(
            target_id=command.target_id,
            new_trace_id=trace_id,
            parent_trace_id=parent_trace_id,
            actor=command.actor,
            reason=command.reason.strip(),
            modified_payload=command.payload_override,
        )
        if replay_res.is_err:
            err = replay_res.unwrap_err()
            await self._ledger_repo.mark_status(
                replay_id, status=ReplayStatus.FAILED, error_message=err.message
            )
            logger.error(
                "replay_execution_failed",
                replay_id=replay_id,
                target_id=command.target_id,
                error_code=err.code,
                error_message=err.message,
            )
            return Result.fail(err)

        await self._ledger_repo.mark_status(replay_id, status=ReplayStatus.IN_FLIGHT)
        return Result.ok(
            ReplayExecutionResultDTO(
                replay_id=replay_id,
                target_id=command.target_id,
                target_type=command.target_type,
                trace_id=trace_id,
                target_stage=command.target_stage,
                status=ReplayStatus.IN_FLIGHT,
                initiated_at_utc=initiated_at,
            )
        )
