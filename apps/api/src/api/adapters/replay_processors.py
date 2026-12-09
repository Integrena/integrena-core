"""Production 4-stage StageReplayProcessorPort adapters wired into UniversalReplayCoordinator."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime

import structlog

from ami import ObjectStoragePort
from api.adapters.temporal_ops import ReplayKind
from api.ports import OpsStorePort, ReplayWorkflowDispatcherPort, TemporalOpsPort
from canonical import (
    BatchManifest,
    DeliveryLedgerEntry,
    DeliveryStatus,
    DomainError,
    ExtractionJob,
    ExtractionSlice,
    ExtractionSliceStatus,
    JsonDict,
    Result,
)
from replay import (
    ReplayPreviewResponseDTO,
    ReplayStage,
    ReplayTargetType,
    StageReplayProcessorPort,
)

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
    return DomainError(
        code="REPLAY_TARGET_NOT_FOUND",
        message=f"Target '{target_id}' was not found for stage {stage.value}.",
        remediation_hint="Verify the batch, slice, extraction job, or delivery ID before replaying.",
        retryable=False,
    )


class _BaseStageReplayProcessor(ABC):
    """Shared base providing artifact verification, preview construction, and Temporal dispatch."""

    stage: ReplayStage

    def __init__(
        self,
        *,
        ops_store: OpsStorePort,
        object_storage: ObjectStoragePort,
        temporal_ops: TemporalOpsPort | None,
        workflow_dispatcher: ReplayWorkflowDispatcherPort | None,
    ) -> None:
        self._ops_store = ops_store
        self._object_storage = object_storage
        self._temporal_ops = temporal_ops
        self._workflow_dispatcher = workflow_dispatcher

    async def _resolve_batch_for_target(
        self, target_id: str
    ) -> tuple[BatchManifest, ExtractionSlice | None] | None:
        direct_batch = await self._ops_store.get_batch_by_id(target_id)
        if direct_batch is not None:
            return (direct_batch, None)
        slc = await self._ops_store.get_extraction_slice_by_id(target_id)
        if slc is not None and slc.batch_manifest_id is not None:
            linked_batch = await self._ops_store.get_batch_by_id(slc.batch_manifest_id)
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
                DomainError(
                    code=missing_code,
                    message=missing_message,
                    remediation_hint=hint,
                    retryable=False,
                )
            )
        exists_res = await self._object_storage.exists(uri)
        if exists_res.is_err:
            return Result.fail(exists_res.unwrap_err())
        if not exists_res.unwrap():
            return Result.fail(
                DomainError(
                    code=missing_code,
                    message=f"Object Storage artifact '{uri}' does not exist.",
                    remediation_hint=hint,
                    retryable=False,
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


class SourceRefetchReplayProcessor(_BaseStageReplayProcessor):
    """Stage 0 processor re-fetching raw intervals from upstream HES via Temporal."""

    stage = ReplayStage.STAGE_0_SOURCE_REFETCH

    async def _resolve_target(self, target_id: str) -> Result[_ResolvedStageTarget, DomainError]:
        slc = await self._ops_store.get_extraction_slice_by_id(target_id)
        if slc is not None:
            if slc.status is ExtractionSliceStatus.DELIVERED:
                return Result.fail(
                    DomainError(
                        code="SLICE_ALREADY_DELIVERED",
                        message=(
                            f"Slice '{slc.id}' is already DELIVERED and cannot be re-fetched via Stage 0."
                        ),
                        remediation_hint=(
                            "Use Stage 1 Bronze or Stage 3 Silver Egress replay instead."
                        ),
                        retryable=False,
                    )
                )
            job = await self._ops_store.get_extraction_job_by_id(slc.job_id)
            return Result.ok(
                _ResolvedStageTarget(
                    target_id=slc.id,
                    target_type=ReplayTargetType.SLICE,
                    affected_entity_count=1,
                    total_record_count=slc.meter_count,
                    window_start_utc=slc.slice_start_utc,
                    window_end_utc=slc.slice_end_utc,
                    correlation_id=job.correlation_id if job is not None else slc.job_id,
                    job_id=slc.job_id,
                )
            )

        job_pair: (
            tuple[ExtractionJob, tuple[ExtractionSlice, ...]] | None
        ) = await self._ops_store.get_extraction_job_with_slices(target_id)
        if job_pair is not None:
            job, slices = job_pair
            return Result.ok(
                _ResolvedStageTarget(
                    target_id=job.id,
                    target_type=ReplayTargetType.BATCH,
                    affected_entity_count=max(1, len(slices)),
                    total_record_count=sum(s.meter_count for s in slices),
                    window_start_utc=job.range_start_utc,
                    window_end_utc=job.range_end_utc,
                    correlation_id=job.correlation_id,
                    job_id=job.id,
                )
            )

        batch = await self._ops_store.get_batch_by_id(target_id)
        if batch is not None:
            return Result.ok(
                _ResolvedStageTarget(
                    target_id=batch.id,
                    target_type=ReplayTargetType.BATCH,
                    affected_entity_count=1,
                    total_record_count=batch.raw_row_count,
                    window_start_utc=batch.received_at_utc,
                    window_end_utc=batch.normalized_at_utc or batch.received_at_utc,
                    correlation_id=batch.correlation_id or batch.id,
                )
            )

        return Result.fail(_not_found_error(self.stage, target_id))

    async def _dispatch_replay(
        self,
        resolved: _ResolvedStageTarget,
        *,
        new_trace_id: str,
        actor_subject: str,
        reason: str,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        _ = new_trace_id
        if self._temporal_ops is None:
            return Result.fail(
                DomainError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal operations adapter is not configured on ApiRuntime.",
                    remediation_hint="Wire TemporalOpsAdapter before executing Stage 0 replay.",
                    retryable=True,
                )
            )
        return await self._temporal_ops.trigger_slice_replay(
            job_id=resolved.job_id or resolved.target_id,
            slice_id=resolved.target_id,
            correlation_id=resolved.correlation_id,
            actor_subject=actor_subject,
            reason=reason,
            payload_override=payload_override,
        )


class BronzeReplayProcessor(_BaseStageReplayProcessor):
    """Stage 1 processor replaying immutable WORM Bronze payloads through Pre-VEE normalization."""

    stage = ReplayStage.STAGE_1_BRONZE_RAW

    async def _resolve_target(self, target_id: str) -> Result[_ResolvedStageTarget, DomainError]:
        loaded = await self._resolve_batch_for_target(target_id)
        if loaded is None:
            return Result.fail(_not_found_error(self.stage, target_id))
        batch, _ = loaded
        uri_res = await self._require_storage_artifact(
            batch.bronze_uri,
            missing_code="BRONZE_ARTIFACT_MISSING",
            missing_message=f"Batch '{batch.id}' has no Bronze raw payload URI.",
            hint="Verify MinIO / S3 Bronze WORM object availability.",
        )
        if uri_res.is_err:
            return Result.fail(uri_res.unwrap_err())
        return Result.ok(
            _ResolvedStageTarget(
                target_id=batch.id,
                target_type=ReplayTargetType.BATCH,
                affected_entity_count=1,
                total_record_count=batch.raw_row_count,
                window_start_utc=batch.received_at_utc,
                window_end_utc=batch.normalized_at_utc or batch.received_at_utc,
                correlation_id=batch.correlation_id or batch.id,
                artifact_uri=uri_res.unwrap(),
            )
        )

    async def _dispatch_replay(
        self,
        resolved: _ResolvedStageTarget,
        *,
        new_trace_id: str,
        actor_subject: str,
        reason: str,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        if self._workflow_dispatcher is None:
            return Result.fail(
                DomainError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal replay dispatcher is not configured on ApiRuntime.",
                    remediation_hint="Wire TemporalOpsAdapter on ApiRuntime before Stage 1 replay.",
                    retryable=True,
                )
            )
        return await self._workflow_dispatcher.trigger_stage_replay(
            replay_kind=ReplayKind.BRONZE_REPLAY.value,
            target_id=resolved.target_id,
            correlation_id=resolved.correlation_id,
            actor_subject=actor_subject,
            reason=reason,
            artifact_uri=resolved.artifact_uri,
            trace_id=new_trace_id,
            payload_override=payload_override,
        )


class QuarantineReplayProcessor(_BaseStageReplayProcessor):
    """Stage 2 processor reprocessing quarantined rows from Parquet after MeterAsset remediation."""

    stage = ReplayStage.STAGE_2_QUARANTINE

    async def _resolve_target(self, target_id: str) -> Result[_ResolvedStageTarget, DomainError]:
        loaded = await self._resolve_batch_for_target(target_id)
        if loaded is None:
            return Result.fail(_not_found_error(self.stage, target_id))
        batch, _ = loaded
        uri_res = await self._require_storage_artifact(
            batch.quarantine_uri,
            missing_code="NO_QUARANTINE_ARTIFACT",
            missing_message=f"Batch '{batch.id}' has no quarantine Parquet artifact to replay.",
            hint="Select a batch with quarantined_row_count > 0.",
        )
        if uri_res.is_err:
            return Result.fail(uri_res.unwrap_err())
        return Result.ok(
            _ResolvedStageTarget(
                target_id=batch.id,
                target_type=ReplayTargetType.BATCH,
                affected_entity_count=1,
                total_record_count=batch.quarantined_row_count,
                window_start_utc=batch.received_at_utc,
                window_end_utc=batch.normalized_at_utc or batch.received_at_utc,
                correlation_id=batch.correlation_id or batch.id,
                artifact_uri=uri_res.unwrap(),
            )
        )

    async def _dispatch_replay(
        self,
        resolved: _ResolvedStageTarget,
        *,
        new_trace_id: str,
        actor_subject: str,
        reason: str,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        _ = new_trace_id
        if self._temporal_ops is None or resolved.artifact_uri is None:
            return Result.fail(
                DomainError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal operations adapter is not configured on ApiRuntime.",
                    remediation_hint="Wire TemporalOpsAdapter before Stage 2 quarantine replay.",
                    retryable=True,
                )
            )
        return await self._temporal_ops.trigger_quarantine_reprocess(
            batch_id=resolved.target_id,
            quarantine_uri=resolved.artifact_uri,
            actor_subject=actor_subject,
            reason=reason,
            payload_override=payload_override,
        )


class SilverEgressReplayProcessor(_BaseStageReplayProcessor):
    """Stage 3 processor re-driving failed outbound Silver/MDM/ERP deliveries from the Delivery Ledger."""

    stage = ReplayStage.STAGE_3_SILVER_EGRESS

    async def _resolve_target(self, target_id: str) -> Result[_ResolvedStageTarget, DomainError]:
        delivery: DeliveryLedgerEntry | None = await self._ops_store.get_delivery_by_id(target_id)
        if delivery is not None:
            if delivery.status in (DeliveryStatus.DELIVERED, DeliveryStatus.IN_FLIGHT):
                return Result.fail(
                    DomainError(
                        code="DELIVERY_NOT_REPLAYABLE",
                        message=(
                            f"Delivery '{delivery.id}' is currently {delivery.status.value} "
                            "and cannot be replayed."
                        ),
                        remediation_hint="Only FAILED or RETRYING delivery ledger entries can be replayed.",
                        retryable=False,
                    )
                )
            return Result.ok(
                _ResolvedStageTarget(
                    target_id=delivery.id,
                    target_type=ReplayTargetType.RECORD,
                    affected_entity_count=1,
                    total_record_count=delivery.record_count,
                    window_start_utc=delivery.created_at_utc,
                    window_end_utc=delivery.updated_at_utc,
                    correlation_id=delivery.correlation_id or delivery.id,
                    artifact_uri=delivery.outbound_payload_uri,
                )
            )

        batch = await self._ops_store.get_batch_by_id(target_id)
        if batch is not None:
            uri_res = await self._require_storage_artifact(
                batch.silver_uri,
                missing_code="SILVER_ARTIFACT_MISSING",
                missing_message=f"Batch '{batch.id}' has no Silver Parquet artifact for Stage 3 replay.",
                hint="Run Stage 1 Bronze normalization before replaying Silver egress.",
            )
            if uri_res.is_err:
                return Result.fail(uri_res.unwrap_err())
            return Result.ok(
                _ResolvedStageTarget(
                    target_id=batch.id,
                    target_type=ReplayTargetType.BATCH,
                    affected_entity_count=1,
                    total_record_count=batch.valid_row_count,
                    window_start_utc=batch.received_at_utc,
                    window_end_utc=batch.normalized_at_utc or batch.received_at_utc,
                    correlation_id=batch.correlation_id or batch.id,
                    artifact_uri=uri_res.unwrap(),
                )
            )

        return Result.fail(_not_found_error(self.stage, target_id))

    async def _dispatch_replay(
        self,
        resolved: _ResolvedStageTarget,
        *,
        new_trace_id: str,
        actor_subject: str,
        reason: str,
        payload_override: JsonDict | None = None,
    ) -> Result[str, DomainError]:
        if self._workflow_dispatcher is None:
            return Result.fail(
                DomainError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal replay dispatcher is not configured on ApiRuntime.",
                    remediation_hint="Wire TemporalOpsAdapter before Stage 3 egress replay.",
                    retryable=True,
                )
            )
        return await self._workflow_dispatcher.trigger_stage_replay(
            replay_kind=ReplayKind.DELIVERY_REPLAY.value,
            target_id=resolved.target_id,
            correlation_id=resolved.correlation_id,
            actor_subject=actor_subject,
            reason=reason,
            artifact_uri=resolved.artifact_uri,
            trace_id=new_trace_id,
            payload_override=payload_override,
        )


def build_default_stage_processors(
    *,
    ops_store: OpsStorePort,
    object_storage: ObjectStoragePort,
    temporal_ops: TemporalOpsPort | None,
    workflow_dispatcher: ReplayWorkflowDispatcherPort | None,
) -> tuple[StageReplayProcessorPort, ...]:
    """Assemble all 4 concrete stage replay processors for UniversalReplayCoordinator."""
    return (
        SourceRefetchReplayProcessor(
            ops_store=ops_store,
            object_storage=object_storage,
            temporal_ops=temporal_ops,
            workflow_dispatcher=workflow_dispatcher,
        ),
        BronzeReplayProcessor(
            ops_store=ops_store,
            object_storage=object_storage,
            temporal_ops=temporal_ops,
            workflow_dispatcher=workflow_dispatcher,
        ),
        QuarantineReplayProcessor(
            ops_store=ops_store,
            object_storage=object_storage,
            temporal_ops=temporal_ops,
            workflow_dispatcher=workflow_dispatcher,
        ),
        SilverEgressReplayProcessor(
            ops_store=ops_store,
            object_storage=object_storage,
            temporal_ops=temporal_ops,
            workflow_dispatcher=workflow_dispatcher,
        ),
    )
