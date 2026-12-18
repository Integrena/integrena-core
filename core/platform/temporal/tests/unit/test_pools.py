"""Unit tests for domain-agnostic Temporal worker tier pool builders."""

from __future__ import annotations

from typing import cast

import pytest
from temporalio import activity, workflow
from temporalio.client import Client

from temporal import (
    DEFAULT_EGRESS_RATE_LIMIT_RPS,
    ActivityQueueTarget,
    WorkflowCatalog,
    WorkflowTaskQueue,
    activity_tier,
    build_batch_worker,
    build_critical_worker,
    build_default_worker,
    workflow_tier,
)


@workflow_tier(
    WorkflowTaskQueue.CRITICAL,
    required_activities=("custom.critical_check",),
)
@workflow.defn(name="custom.CriticalCheckWorkflow")
class _CustomCriticalWorkflow:
    @workflow.run
    async def run(self) -> str:
        return "ok"


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=("custom.default_step",),
)
@workflow.defn(name="custom.DefaultStepWorkflow")
class _CustomDefaultWorkflow:
    @workflow.run
    async def run(self) -> str:
        return "ok"


@workflow_tier(
    WorkflowTaskQueue.BATCH,
    required_activities=("custom.batch_export",),
)
@workflow.defn(name="custom.BatchExportWorkflow")
class _CustomBatchExportWorkflow:
    @workflow.run
    async def run(self) -> str:
        return "ok"


@workflow_tier(WorkflowTaskQueue.CRITICAL)
@workflow.defn(name="custom.WrongTierWorkflow")
class _WrongTierWorkflow:
    @workflow.run
    async def run(self) -> str:
        return "ok"


@pytest.mark.unit
def test_default_egress_rate_limit_constant_is_positive() -> None:
    assert DEFAULT_EGRESS_RATE_LIMIT_RPS > 0


@pytest.mark.unit
def test_build_critical_worker_rejects_missing_required_activity() -> None:
    with pytest.raises(ValueError, match=r"custom\.critical_check"):
        build_critical_worker(
            client=cast("Client", object()),
            workflow_catalog=WorkflowCatalog.from_workflows((_CustomCriticalWorkflow,)),
            activity_handlers=(),
        )


@pytest.mark.unit
def test_build_default_worker_rejects_missing_required_activity() -> None:
    with pytest.raises(ValueError, match=r"custom\.default_step"):
        build_default_worker(
            client=cast("Client", object()),
            workflow_catalog=WorkflowCatalog.from_workflows((_CustomDefaultWorkflow,)),
            activity_handlers=(),
        )


@pytest.mark.unit
def test_build_batch_worker_validates_extra_workflow_required_activities() -> None:
    with pytest.raises(ValueError, match=r"custom\.batch_export"):
        build_batch_worker(
            client=cast("Client", object()),
            workflow_catalog=WorkflowCatalog.from_workflows(()),
            extra_workflows=(_CustomBatchExportWorkflow,),
        )


@pytest.mark.unit
def test_build_batch_worker_rejects_wrong_tier_extra_workflow() -> None:
    with pytest.raises(ValueError, match="declares tier 'critical'"):
        build_batch_worker(
            client=cast("Client", object()),
            workflow_catalog=WorkflowCatalog.from_workflows(()),
            extra_workflows=(_WrongTierWorkflow,),
        )


@pytest.mark.unit
def test_build_batch_worker_rejects_wrong_tier_extra_activity() -> None:
    @activity_tier(ActivityQueueTarget.EGRESS)
    @activity.defn(name="custom.egress_only")
    async def _egress_only() -> str:
        return "ok"

    with pytest.raises(ValueError, match="declares target 'egress'"):
        build_batch_worker(
            client=cast("Client", object()),
            workflow_catalog=WorkflowCatalog.from_workflows(()),
            extra_activities=(_egress_only,),
        )


@pytest.mark.unit
def test_build_batch_worker_rejects_duplicate_extra_activity() -> None:
    @activity_tier(ActivityQueueTarget.BATCH)
    @activity.defn(name="custom.dup_batch_act")
    async def _dup_batch_act() -> str:
        return "ok"

    with pytest.raises(ValueError, match="Duplicate Temporal activity name"):
        build_batch_worker(
            client=cast("Client", object()),
            workflow_catalog=WorkflowCatalog.from_workflows(()),
            extra_activities=(_dup_batch_act, _dup_batch_act),
        )
