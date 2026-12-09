"""Replay coordinator and polymorphic stage processor ports."""

from __future__ import annotations

from typing import Protocol

from canonical import DomainError, JsonDict, Result
from replay.domain.dtos import (
    ExecuteReplayCommandDTO,
    ReplayAuditRecord,
    ReplayExecutionResultDTO,
    ReplayPreviewRequestDTO,
    ReplayPreviewResponseDTO,
)
from replay.domain.enums import ReplayStage, ReplayStatus


class ReplayLedgerRepositoryPort(Protocol):
    """Port for idempotent, reason-audited 4-stage replay ledger persistence."""

    async def get_by_idempotency_key(self, idempotency_key: str) -> ReplayAuditRecord | None: ...

    async def create_record(self, record: ReplayAuditRecord) -> Result[bool, DomainError]: ...

    async def mark_status(
        self,
        replay_id: str,
        *,
        status: ReplayStatus,
        error_message: str | None = None,
    ) -> None: ...


class StageReplayProcessorPort(Protocol):
    """Polymorphic stage processor implemented per pipeline stage."""

    stage: ReplayStage

    async def preview_replay(
        self,
        target_id: str,
        modified_payload: JsonDict | None = None,
    ) -> Result[ReplayPreviewResponseDTO, DomainError]: ...

    async def replay_stage(
        self,
        target_id: str,
        new_trace_id: str,
        parent_trace_id: str,
        *,
        actor: str,
        reason: str,
        modified_payload: JsonDict | None = None,
    ) -> Result[bool, DomainError]: ...


class ReplayCoordinatorPort(Protocol):
    """Abstract port for previewing and initiating 4-stage pipeline replays."""

    async def preview(
        self, request: ReplayPreviewRequestDTO
    ) -> Result[ReplayPreviewResponseDTO, DomainError]: ...

    async def execute(
        self, command: ExecuteReplayCommandDTO
    ) -> Result[ReplayExecutionResultDTO, DomainError]: ...

    def register_processor(self, processor: StageReplayProcessorPort) -> None: ...
