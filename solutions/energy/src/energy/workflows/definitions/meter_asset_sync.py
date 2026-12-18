"""Deterministic Temporal workflow synchronizing an SCD-2 MeterAsset to ERP/CIS master data."""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow

from energy.workflows.contracts import (
    ErpSyncOutcomeDto,
    MeterAssetSyncInput,
    ParentLinkedSignal,
    SyncMeterAssetActivityRequestDto,
)
from energy.workflows.definitions._parent_wait import (
    ACTIVITY_CHECK_PARENT_GEM,
    await_parent_service_point_link,
    buffer_parent_linked_signal,
)
from temporal.contracts import WorkflowTaskQueue
from temporal.errors import build_activity_retry_policy
from temporal.registry import workflow_tier

_ACTIVITY_SYNC_METER_ASSET = "energy.sync_meter_asset"


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(ACTIVITY_CHECK_PARENT_GEM, _ACTIVITY_SYNC_METER_ASSET),
)
@workflow.defn(name="energy.MeterAssetSyncWorkflow")
class MeterAssetSyncWorkflow:
    """Durable workflow syncing a canonical MeterAsset with validated Signal parent GEM waiting."""

    def __init__(self) -> None:
        self._parent_signals: list[ParentLinkedSignal] = []

    @workflow.signal(name="parent_entity_linked")
    def parent_entity_linked(self, signal: ParentLinkedSignal) -> None:
        buffer_parent_linked_signal(self._parent_signals, signal)

    @workflow.run
    async def run(self, cmd: MeterAssetSyncInput) -> ErpSyncOutcomeDto:
        parent_ready, external_sp_id = await await_parent_service_point_link(
            required_service_point_id=cmd.required_service_point_id,
            target_system=cmd.target_system,
            timeout_seconds=cmd.parent_wait_timeout_seconds,
            signal_buffer=self._parent_signals,
        )
        if not parent_ready:
            return ErpSyncOutcomeDto(
                canonical_id=cmd.meter_serial,
                target_system=cmd.target_system,
                external_entity_id=None,
                delivery_ledger_id=None,
                skipped_unchanged=False,
                parent_wait_timed_out=True,
            )

        outcome: ErpSyncOutcomeDto = await workflow.execute_activity(
            _ACTIVITY_SYNC_METER_ASSET,
            SyncMeterAssetActivityRequestDto(
                meter_serial=cmd.meter_serial,
                target_system=cmd.target_system,
                idempotency_key=cmd.idempotency_key,
                correlation_id=cmd.correlation_id,
                external_service_point_id=external_sp_id,
            ),
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(minutes=2),
            retry_policy=build_activity_retry_policy(
                initial_interval_seconds=2.0,
                maximum_interval_seconds=120.0,
                maximum_attempts=5,
            ),
            result_type=ErpSyncOutcomeDto,
        )
        return outcome
