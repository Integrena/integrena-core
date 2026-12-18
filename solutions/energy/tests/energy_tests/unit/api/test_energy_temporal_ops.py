"""Unit tests for EnergyTemporalOpsAdapter progress query, slice replay, and quarantine reprocess."""

from __future__ import annotations

import pytest

from energy.api.adapters import DEFAULT_PROGRESS_QUERY_NAME, EnergyTemporalOpsAdapter, ReplayKind
from seedwork import Result, TransientError

from ._energy_fakes import FakeReplayDispatcherPort, FakeWorkflowQueryPort


@pytest.mark.unit
async def test_energy_temporal_ops_query_progress_parses_live_counters() -> None:
    query_port = FakeWorkflowQueryPort(
        {
            "wf-active": Result.ok(
                {
                    "correlation_id": "corr-99",
                    "total_slices": 10,
                    "dispatched_slices": 8,
                    "completed_slices": 5,
                    "failed_slices": 1,
                    "timed_out_slices": 0,
                }
            )
        }
    )
    adapter = EnergyTemporalOpsAdapter(
        workflow_query=query_port,
        replay_dispatcher=FakeReplayDispatcherPort(),
    )

    res = await adapter.query_extraction_progress("wf-active")
    assert res.is_ok
    progress = res.unwrap()
    assert progress is not None
    assert progress.correlation_id == "corr-99"
    assert progress.total_slices == 10
    assert progress.dispatched_slices == 8
    assert progress.completed_slices == 5
    assert progress.failed_slices == 1
    assert query_port.queries == [("wf-active", DEFAULT_PROGRESS_QUERY_NAME)]

    blank_res = await adapter.query_extraction_progress("   ")
    assert blank_res.is_ok
    assert blank_res.unwrap() is None


@pytest.mark.unit
async def test_energy_temporal_ops_query_handles_empty_or_non_mapping_payload() -> None:
    query_port = FakeWorkflowQueryPort(
        {
            "wf-missing": Result.ok(None),
            "wf-scalar": Result.ok("unexpected"),
        }
    )
    adapter = EnergyTemporalOpsAdapter(
        workflow_query=query_port,
        replay_dispatcher=FakeReplayDispatcherPort(),
    )

    missing_res = await adapter.query_extraction_progress("wf-missing")
    assert missing_res.is_ok
    assert missing_res.unwrap() is None

    scalar_res = await adapter.query_extraction_progress("wf-scalar")
    assert scalar_res.is_ok
    assert scalar_res.unwrap() is None


@pytest.mark.unit
async def test_energy_temporal_ops_query_propagates_unavailable_error() -> None:
    query_port = FakeWorkflowQueryPort(
        {
            "wf-err": Result.fail(
                TransientError(code="TEMPORAL_UNAVAILABLE", message="Temporal transport error")
            )
        }
    )
    adapter = EnergyTemporalOpsAdapter(
        workflow_query=query_port,
        replay_dispatcher=FakeReplayDispatcherPort(),
    )

    res = await adapter.query_extraction_progress("wf-err")
    assert res.is_err
    assert res.unwrap_err().code == "TEMPORAL_UNAVAILABLE"


@pytest.mark.unit
async def test_energy_temporal_ops_query_fails_closed_when_unconfigured() -> None:
    adapter = EnergyTemporalOpsAdapter(
        workflow_query=None,
        replay_dispatcher=FakeReplayDispatcherPort(),
    )

    res = await adapter.query_extraction_progress("wf-active")
    assert res.is_err
    assert res.unwrap_err().code == "TEMPORAL_UNAVAILABLE"


@pytest.mark.unit
async def test_energy_temporal_ops_dispatches_slice_replay_payload() -> None:
    dispatcher = FakeReplayDispatcherPort()
    adapter = EnergyTemporalOpsAdapter(
        workflow_query=FakeWorkflowQueryPort(),
        replay_dispatcher=dispatcher,
    )

    res = await adapter.trigger_slice_replay(
        job_id="ig_job_1",
        slice_id="ig_slc_1",
        correlation_id="corr-1",
        actor_subject="usr_admin",
        reason="Retry HES timeout",
        payload_override={"meter_serials": ["LG-1001"]},
    )
    assert res.is_ok
    assert res.unwrap().startswith("replay:slice_replay:ig_slc_1:")
    assert len(dispatcher.dispatched) == 1
    sent = dispatcher.dispatched[0]
    assert sent.replay_kind == ReplayKind.SLICE_REPLAY.value
    assert sent.target_id == "ig_slc_1"
    assert sent.correlation_id == "corr-1"
    assert sent.payload_override == {"meter_serials": ["LG-1001"]}


@pytest.mark.unit
async def test_energy_temporal_ops_dispatches_quarantine_reprocess_payload() -> None:
    dispatcher = FakeReplayDispatcherPort()
    adapter = EnergyTemporalOpsAdapter(
        workflow_query=FakeWorkflowQueryPort(),
        replay_dispatcher=dispatcher,
    )

    res = await adapter.trigger_quarantine_reprocess(
        batch_id="ig_bat_1",
        quarantine_uri="quarantine/q.parquet",
        actor_subject="usr_admin",
        reason="Asset synced",
    )
    assert res.is_ok
    assert res.unwrap().startswith("replay:quarantine_reprocess:ig_bat_1:")
    assert len(dispatcher.dispatched) == 1
    sent = dispatcher.dispatched[0]
    assert sent.replay_kind == ReplayKind.QUARANTINE_REPROCESS.value
    assert sent.target_id == "ig_bat_1"
    assert sent.artifact_uri == "quarantine/q.parquet"


@pytest.mark.unit
async def test_energy_temporal_ops_replays_fail_closed_when_dispatcher_unconfigured() -> None:
    adapter = EnergyTemporalOpsAdapter(
        workflow_query=FakeWorkflowQueryPort(),
        replay_dispatcher=None,
    )

    slice_res = await adapter.trigger_slice_replay(
        job_id="ig_job_1",
        slice_id="ig_slc_1",
        correlation_id="corr-1",
        actor_subject="usr_admin",
        reason="Retry slice",
    )
    assert slice_res.is_err
    assert slice_res.unwrap_err().code == "TEMPORAL_UNAVAILABLE"

    quar_res = await adapter.trigger_quarantine_reprocess(
        batch_id="ig_bat_1",
        quarantine_uri="quarantine/q.parquet",
        actor_subject="usr_admin",
        reason="Reprocess batch",
    )
    assert quar_res.is_err
    assert quar_res.unwrap_err().code == "TEMPORAL_UNAVAILABLE"
