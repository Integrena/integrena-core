"""Unit tests for Temporal schedule cadence parsing and TemporalScheduleManager."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import timedelta

import pytest
from temporalio.client import Schedule, ScheduleOverlapPolicy, ScheduleUpdate, ScheduleUpdateInput
from temporalio.service import RPCError, RPCStatusCode

from temporal.contracts import WorkflowTaskQueue, egress_task_queue
from temporal.schedules import TemporalScheduleManager, parse_schedule_interval


class _FakeScheduleHandle:
    def __init__(
        self,
        *,
        fail_update: bool = False,
        delete_status: RPCStatusCode | None = None,
        trigger_fail: bool = False,
    ) -> None:
        self.updated = False
        self.deleted = False
        self.triggered = False
        self._fail_update = fail_update
        self._delete_status = delete_status
        self._trigger_fail = trigger_fail

    async def update(
        self,
        updater: Callable[[ScheduleUpdateInput], Awaitable[ScheduleUpdate | None]],
    ) -> None:
        if self._fail_update:
            raise RPCError("update boom", RPCStatusCode.INTERNAL, b"")
        _ = updater
        self.updated = True

    async def delete(self) -> None:
        if self._delete_status is not None:
            raise RPCError("delete err", self._delete_status, b"")
        self.deleted = True

    async def trigger(self, *, overlap: ScheduleOverlapPolicy | None = None) -> None:
        _ = overlap
        if self._trigger_fail:
            raise RPCError("trigger err", RPCStatusCode.NOT_FOUND, b"")
        self.triggered = True


class _FakeScheduleClient:
    def __init__(
        self,
        *,
        create_status: RPCStatusCode | None = None,
        handle: _FakeScheduleHandle | None = None,
    ) -> None:
        self._create_status = create_status
        self.handle = handle or _FakeScheduleHandle()
        self.created_ids: list[str] = []

    async def create_schedule(self, id: str, schedule: Schedule) -> _FakeScheduleHandle:
        _ = schedule
        if self._create_status is not None:
            raise RPCError("create err", self._create_status, b"")
        self.created_ids.append(id)
        return self.handle

    def get_schedule_handle(self, id: str) -> _FakeScheduleHandle:
        _ = id
        return self.handle


@pytest.mark.unit
def test_parse_schedule_interval_supports_human_durations() -> None:
    res = parse_schedule_interval("15m")
    assert res.is_ok
    assert res.unwrap().interval == timedelta(minutes=15)
    assert res.unwrap().cron_expression is None

    res_hours = parse_schedule_interval("6h")
    assert res_hours.is_ok
    assert res_hours.unwrap().interval == timedelta(hours=6)

    res_days = parse_schedule_interval("1d")
    assert res_days.is_ok
    assert res_days.unwrap().interval == timedelta(days=1)


@pytest.mark.unit
def test_parse_schedule_interval_supports_five_field_cron() -> None:
    res = parse_schedule_interval("*/15 * * * *")
    assert res.is_ok
    assert res.unwrap().cron_expression == "*/15 * * * *"
    assert res.unwrap().interval is None


@pytest.mark.unit
def test_parse_schedule_interval_rejects_sub_minute_durations() -> None:
    too_short = parse_schedule_interval("30s")
    assert too_short.is_err
    assert too_short.unwrap_err().code == "SCHEDULE_INTERVAL_TOO_SHORT"


@pytest.mark.unit
def test_parse_schedule_interval_rejects_invalid_cron_expressions() -> None:
    for bad in (
        "every-tuesday",
        "   ",
        "every day at noon sharp",
        "60 * * * *",
        "*/0 * * * *",
        "0 25 * * *",
        "0 0 32 * *",
        "0 0 * 13 *",
        "0 0 * * 8",
        "10-5 * * * *",
    ):
        res = parse_schedule_interval(bad)
        assert res.is_err, f"Expected '{bad}' to be rejected"
        assert res.unwrap_err().code == "INVALID_SCHEDULE_INTERVAL"


@pytest.mark.unit
async def test_temporal_schedule_manager_upsert_delete_trigger() -> None:
    mgr = TemporalScheduleManager()

    client_create = _FakeScheduleClient()
    res = await mgr.upsert_schedule(
        client_create,
        schedule_id="sched-1",
        workflow_name="energy.ConnectionEntitySyncWorkflow",
        workflow_id_prefix="sync-1",
        workflow_arg={"connection_id": "c1"},
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        schedule_interval="15m",
    )
    assert res.is_ok
    assert client_create.created_ids == ["sched-1"]

    client_exists = _FakeScheduleClient(create_status=RPCStatusCode.ALREADY_EXISTS)
    res_upd = await mgr.upsert_schedule(
        client_exists,
        schedule_id="sched-2",
        workflow_name="energy.ConnectionEntitySyncWorkflow",
        workflow_id_prefix="sync-2",
        workflow_arg={"connection_id": "c1"},
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        schedule_interval="*/15 * * * *",
    )
    assert res_upd.is_ok
    assert client_exists.handle.updated is True

    client_err = _FakeScheduleClient(create_status=RPCStatusCode.UNAVAILABLE)
    res_err = await mgr.upsert_schedule(
        client_err,
        schedule_id="sched-3",
        workflow_name="energy.ConnectionEntitySyncWorkflow",
        workflow_id_prefix="sync-3",
        workflow_arg={},
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        schedule_interval="1h",
    )
    assert res_err.is_err
    assert res_err.unwrap_err().code == "TEMPORAL_SCHEDULE_CREATE_FAILED"

    client_upd_err = _FakeScheduleClient(
        create_status=RPCStatusCode.ALREADY_EXISTS,
        handle=_FakeScheduleHandle(fail_update=True),
    )
    res_upd_err = await mgr.upsert_schedule(
        client_upd_err,
        schedule_id="sched-4",
        workflow_name="energy.ConnectionEntitySyncWorkflow",
        workflow_id_prefix="sync-4",
        workflow_arg={},
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        schedule_interval="1h",
    )
    assert res_upd_err.is_err
    assert res_upd_err.unwrap_err().code == "TEMPORAL_SCHEDULE_UPDATE_FAILED"

    bad_cadence = await mgr.upsert_schedule(
        client_create,
        schedule_id="sched-bad",
        workflow_name="energy.ConnectionEntitySyncWorkflow",
        workflow_id_prefix="sync-bad",
        workflow_arg={},
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        schedule_interval="10s",
    )
    assert bad_cadence.is_err

    assert (await mgr.delete_schedule(client_create, schedule_id="sched-1")).is_ok
    client_nf = _FakeScheduleClient(
        handle=_FakeScheduleHandle(delete_status=RPCStatusCode.NOT_FOUND)
    )
    assert (await mgr.delete_schedule(client_nf, schedule_id="sched-nf")).is_ok
    client_df = _FakeScheduleClient(
        handle=_FakeScheduleHandle(delete_status=RPCStatusCode.INTERNAL)
    )
    assert (await mgr.delete_schedule(client_df, schedule_id="sched-df")).is_err

    assert (await mgr.trigger_schedule_now(client_create, schedule_id="sched-1")).is_ok
    client_tf = _FakeScheduleClient(handle=_FakeScheduleHandle(trigger_fail=True))
    assert (await mgr.trigger_schedule_now(client_tf, schedule_id="sched-tf")).is_err


@pytest.mark.unit
def test_workflow_task_queue_exposes_canonical_workload_tiers() -> None:
    assert WorkflowTaskQueue.CRITICAL.value == "critical"
    assert WorkflowTaskQueue.DEFAULT.value == "default"
    assert WorkflowTaskQueue.BATCH.value == "batch"


@pytest.mark.unit
def test_egress_task_queue_normalizes_valid_connection_slugs() -> None:
    assert egress_task_queue("ITRON") == "egress.itron"
    assert egress_task_queue("sap_isu_prod") == "egress.sap_isu_prod"


@pytest.mark.unit
@pytest.mark.parametrize("bad_slug", ["", "   ", "-leading-dash", "has space", "bad/slash"])
def test_egress_task_queue_rejects_invalid_connection_slug(bad_slug: str) -> None:
    with pytest.raises(ValueError, match="connection_slug"):
        egress_task_queue(bad_slug)
