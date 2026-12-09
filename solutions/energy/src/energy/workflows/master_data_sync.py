"""Deterministic Temporal workflow for self-service Master Data Sync (manual, scheduled, webhook)."""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow

from energy.contracts import (
    MasterDataSyncInput,
    MasterDataSyncOutcomeDto,
    UtilityTaskQueue,
)
from temporal.errors import build_activity_retry_policy

_ACTIVITY_EXECUTE_MASTER_DATA_SYNC = "energy.execute_master_data_sync"


@workflow.defn(name="energy.MasterDataSyncWorkflow")
class MasterDataSyncWorkflow:
    """Durable workflow executing connection entity master-data pulls or webhook ingestion."""

    @workflow.run
    async def run(self, cmd: MasterDataSyncInput) -> MasterDataSyncOutcomeDto:
        outcome: MasterDataSyncOutcomeDto = await workflow.execute_activity(
            _ACTIVITY_EXECUTE_MASTER_DATA_SYNC,
            cmd,
            task_queue=UtilityTaskQueue.COMMANDS_ERP.value,
            start_to_close_timeout=timedelta(minutes=10),
            retry_policy=build_activity_retry_policy(maximum_attempts=3),
            result_type=MasterDataSyncOutcomeDto,
        )
        return outcome
