"""Base stage replay processor shared by the 4 Energy StageReplayProcessorPort adapters."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime

import structlog

from energy.api.ports import EnergyOpsStorePort, EnergyTemporalOpsPort
from energy.entities.models import (
    BatchManifest,
    ExtractionSlice,
)
from http_api import PlatformOpsStorePort, ReplayWorkflowDispatcherPort
from replay import (
    ReplayPreviewResponseDTO,
    ReplayStage,
    ReplayTargetType,
)
from seedwork import (
    DomainError,
    JsonDict,
    NotFoundError,
    Result,
    ValidationError,
)
from storage import ObjectStoragePort

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class _ResolvedStageTarget:
    target_id: str
    target_type: ReplayTargetType
    affected_entity_count: int
    total_record_count: int
    window_start_utc: datetime
    window_end_utc: datetime
    correlation_id: str
    artifact_uri: str | None = None
    job_id: str | None = None


def _not_found_error(stage: ReplayStage, target_id: str) -> DomainError:
    return NotFoundError(
        code="REPLAY_TARGET_NOT_FOUND",
        message=f"Target '{target_id}' was not found for stage {stage.value}.",
        remediation_hint="Verify the batch, slice, extraction job, or delivery ID before replaying.",
    )


class _BaseStageReplayProcessor(ABC):
    """Shared base providing artifact verification, preview construction, and Temporal dispatch."""

    stage: ReplayStage

    def __init__(
        self,
        *,
        energy_ops_store: EnergyOpsStorePort,
        platform_ops_store: PlatformOpsStorePort,
        object_storage: ObjectStoragePort,
        temporal_ops: EnergyTemporalOpsPort | None,
        workflow_dispatcher: ReplayWorkflowDispatcherPort | None,
    ) -> None:
        self._energy_ops = energy_ops_store
        self._platform_ops = platform_ops_store
        self._object_storage = object_storage
        self._temporal_ops = temporal_ops
        self._workflow_dispatcher = workflow_dispatcher

    async def _resolve_batch_for_target(
        self, target_id: str
    ) -> tuple[BatchManifest, ExtractionSlice | None] | None:
        direct_batch = await self._energy_ops.get_batch_by_id(target_id)
        if direct_batch is not None:
            return (direct_batch, None)
        slc = await self._energy_ops.get_extraction_slice_by_id(target_id)
        if slc is not None and slc.batch_manifest_id is not None:
            linked_batch = await self._energy_ops.get_batch_by_id(slc.batch_manifest_id)
            if linked_batch is not None:
                return (linked_batch, slc)
        return None

    async def _require_storage_artifact(
        self,
        uri: str | None,
        *,
        missing_code: str,
        missing_message: str,
        hint: str,
    ) -> Result[str, DomainError]:
        if not uri or not uri.strip():
            return Result.fail(
                ValidationError(
                    code=missing_code,
                    message=missing_message,
                    remediation_hint=hint,
                )
            )
        exists_res = await self._object_storage.exists(uri)
        if exists_res.is_err:
            return Result.fail(exists_res.unwrap_err())
        if not exists_res.unwrap():
            return Result.fail(
                NotFoundError(
                    code=missing_code,
                    message=f"Object Storage artifact '{uri}' does not exist.",
                    remediation_hint=hint,
                )
            )
        return Result.ok(uri)

    @abstractmethod
    async def _resolve_target(self, target_id: str) -> Result[_ResolvedStageTarget, DomainError]:
        raise NotImplementedError

    @abstractmethod
    async def _dispatch_replay(
        self,
        resolved: _ResolvedStageTarget,
        *,
        new_trace_id: str,
        actor_subject: str,
        reason: str,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        raise NotImplementedError

    async def preview_replay(
        self,
        target_id: str,
        modified_payload: JsonDict | None = None,
    ) -> Result[ReplayPreviewResponseDTO, DomainError]:
        _ = modified_payload
        resolved_res = await self._resolve_target(target_id)
        if resolved_res.is_err:
            return Result.fail(resolved_res.unwrap_err())
        resolved = resolved_res.unwrap()
        est_seconds = round(max(1.0, min(300.0, resolved.total_record_count * 0.01)), 2)
        return Result.ok(
            ReplayPreviewResponseDTO(
                target_id=resolved.target_id,
                target_type=resolved.target_type,
                target_stage=self.stage,
                affected_entity_count=resolved.affected_entity_count,
                total_record_count=resolved.total_record_count,
                window_start_utc=resolved.window_start_utc,
                window_end_utc=resolved.window_end_utc,
                estimated_duration_seconds=est_seconds,
                will_deliver_to_egress=True,
                requires_idempotency_key=True,
            )
        )

    async def replay_stage(
        self,
        target_id: str,
        new_trace_id: str,
        parent_trace_id: str,
        *,
        actor: str,
        reason: str,
        modified_payload: JsonDict | None = None,
    ) -> Result[bool, DomainError]:
        resolved_res = await self._resolve_target(target_id)
        if resolved_res.is_err:
            return Result.fail(resolved_res.unwrap_err())
        resolved = resolved_res.unwrap()
        dispatch_res = await self._dispatch_replay(
            resolved,
            new_trace_id=new_trace_id,
            actor_subject=actor.strip(),
            reason=reason.strip(),
            payload_override=modified_payload,
        )
        if dispatch_res.is_err:
            return Result.fail(dispatch_res.unwrap_err())
        logger.info(
            "stage_replay_dispatched",
            stage=self.stage.value,
            target_id=resolved.target_id,
            new_trace_id=new_trace_id,
            parent_trace_id=parent_trace_id,
            workflow_id=dispatch_res.unwrap(),
        )
        return Result.ok(True)
