"""Concrete 4-stage Energy StageReplayProcessorPort implementations."""

from __future__ import annotations

from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus
from energy.api.adapters.energy_temporal_ops import ReplayKind
from energy.api.adapters.replay_processors._base import (
    _BaseStageReplayProcessor,
    _not_found_error,
    _ResolvedStageTarget,
)
from energy.entities.models import (
    ExtractionJob,
    ExtractionSlice,
    ExtractionSliceStatus,
)
from replay import ReplayStage, ReplayTargetType
from seedwork import ConflictError, DomainError, JsonDict, Result, TransientError


class SourceRefetchReplayProcessor(_BaseStageReplayProcessor):
    """Stage 0 processor re-fetching raw intervals from upstream HES via Temporal."""

    stage = ReplayStage.STAGE_0_SOURCE_REFETCH

    async def _resolve_target(self, target_id: str) -> Result[_ResolvedStageTarget, DomainError]:
        slc = await self._energy_ops.get_extraction_slice_by_id(target_id)
        if slc is not None:
            if slc.status is ExtractionSliceStatus.DELIVERED:
                return Result.fail(
                    ConflictError(
                        code="SLICE_ALREADY_DELIVERED",
                        message=(
                            f"Slice '{slc.id}' is already DELIVERED and cannot be re-fetched via Stage 0."
                        ),
                        remediation_hint=(
                            "Use Stage 1 Bronze or Stage 3 Silver Egress replay instead."
                        ),
                    )
                )
            job = await self._energy_ops.get_extraction_job_by_id(slc.job_id)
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
        ) = await self._energy_ops.get_extraction_job_with_slices(target_id)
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

        batch = await self._energy_ops.get_batch_by_id(target_id)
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
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal operations adapter is not configured.",
                    remediation_hint="Wire EnergyTemporalOpsAdapter before executing Stage 0 replay.",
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
            hint="Verify S3 / RustFS Bronze WORM object availability.",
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
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal replay dispatcher is not configured.",
                    remediation_hint="Wire ReplayWorkflowDispatcherPort before Stage 1 replay.",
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
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal operations adapter is not configured.",
                    remediation_hint="Wire EnergyTemporalOpsAdapter before Stage 2 quarantine replay.",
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
        delivery: DeliveryLedgerEntry | None = await self._platform_ops.get_delivery_by_id(
            target_id
        )
        if delivery is not None:
            if delivery.status in (DeliveryStatus.DELIVERED, DeliveryStatus.IN_FLIGHT):
                return Result.fail(
                    ConflictError(
                        code="DELIVERY_NOT_REPLAYABLE",
                        message=(
                            f"Delivery '{delivery.id}' is currently {delivery.status.value} "
                            "and cannot be replayed."
                        ),
                        remediation_hint="Only FAILED or RETRYING delivery ledger entries can be replayed.",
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

        batch = await self._energy_ops.get_batch_by_id(target_id)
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
                TransientError(
                    code="TEMPORAL_UNAVAILABLE",
                    message="Temporal replay dispatcher is not configured.",
                    remediation_hint="Wire ReplayWorkflowDispatcherPort before Stage 3 egress replay.",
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
