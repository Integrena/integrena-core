"""Pure Temporal workflows for multi-tenant sandbox & interceptor propagation tests."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow


@dataclass(frozen=True)
class TenantProbeResult:
    parent_activity_tenant: str
    child_activity_tenant: str


@workflow.defn(name="sharding_test_child_wf")
class TenantChildWorkflow:
    @workflow.run
    async def run(self) -> str:
        return str(
            await workflow.execute_activity(
                "sharding_test_read_tenant",
                start_to_close_timeout=timedelta(seconds=5),
            )
        )


@workflow.defn(name="sharding_test_parent_wf")
class TenantParentWorkflow:
    @workflow.run
    async def run(self) -> TenantProbeResult:
        parent_tid = str(
            await workflow.execute_activity(
                "sharding_test_read_tenant",
                start_to_close_timeout=timedelta(seconds=5),
            )
        )
        child_tid = await workflow.execute_child_workflow(
            TenantChildWorkflow.run,
            id=f"{workflow.info().workflow_id}-child",
        )
        return TenantProbeResult(
            parent_activity_tenant=parent_tid,
            child_activity_tenant=child_tid,
        )
