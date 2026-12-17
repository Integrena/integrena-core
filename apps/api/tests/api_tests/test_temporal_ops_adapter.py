"""Unit tests for TemporalOpsAdapter query, workflow dispatch, and transient error handling."""

from __future__ import annotations

import pytest
from temporalio.client import Client
from temporalio.service import RPCError, RPCStatusCode

from api.adapters import TemporalOpsAdapter
from temporal import TemporalConnectionConfig

from ._temporal_replay_fakes import StubTemporalClient, StubWorkflowHandle, adapter_with_stub


@pytest.mark.unit
async def test_temporal_ops_query_progress_parses_live_counters() -> None:
    stub = StubTemporalClient()
    stub.handles["wf-active"] = StubWorkflowHandle(
        workflow_id="wf-active",
        query_result={
            "correlation_id": "corr-99",
            "total_slices": 10,
            "dispatched_slices": 8,
            "completed_slices": 5,
            "failed_slices": 1,
            "timed_out_slices": 0,
        },
    )
    adapter = adapter_with_stub(stub)

    res = await adapter.query_extraction_progress("wf-active")
    assert res.is_ok
    progress = res.unwrap()
    assert progress is not None
    assert progress.correlation_id == "corr-99"
    assert progress.total_slices == 10
    assert progress.completed_slices == 5

    blank_res = await adapter.query_extraction_progress("   ")
    assert blank_res.is_ok
    assert blank_res.unwrap() is None


@pytest.mark.unit
async def test_temporal_ops_query_handles_not_found_gracefully() -> None:
    stub = StubTemporalClient()
    stub.handles["wf-missing"] = StubWorkflowHandle(
        workflow_id="wf-missing",
        query_exc=RPCError("workflow not found", RPCStatusCode.NOT_FOUND, b""),
    )
    adapter = adapter_with_stub(stub)

    res = await adapter.query_extraction_progress("wf-missing")
    assert res.is_ok
    assert res.unwrap() is None


@pytest.mark.unit
async def test_temporal_ops_query_returns_unavailable_on_transport_error() -> None:
    stub = StubTemporalClient()
    stub.handles["wf-err"] = StubWorkflowHandle(
        workflow_id="wf-err",
        query_exc=RPCError("unavailable", RPCStatusCode.UNAVAILABLE, b""),
    )
    adapter = adapter_with_stub(stub)

    res = await adapter.query_extraction_progress("wf-err")
    assert res.is_err
    assert res.unwrap_err().code == "TEMPORAL_UNAVAILABLE"

    await adapter.aclose()


@pytest.mark.unit
async def test_temporal_ops_connect_failure_returns_unavailable() -> None:
    async def _fail_connect(_cfg: TemporalConnectionConfig) -> Client:
        raise OSError("Connection refused")

    adapter = TemporalOpsAdapter(
        connection_config=TemporalConnectionConfig(target_host="localhost:7233"),
        replay_workflow_name="energy.ReplayWorkflow",
        client_connector=_fail_connect,
    )
    res = await adapter.trigger_quarantine_reprocess(
        batch_id="ig_bat_1",
        quarantine_uri="quarantine/q.parquet",
        actor_subject="usr_admin",
        reason="Asset synced",
    )
    assert res.is_err
    assert res.unwrap_err().code == "TEMPORAL_UNAVAILABLE"


@pytest.mark.unit
@pytest.mark.parametrize("wf_name", [None, "", "   "])
async def test_temporal_ops_returns_transient_when_replay_workflow_unconfigured(
    wf_name: str | None,
) -> None:
    async def _connect(_cfg: TemporalConnectionConfig) -> Client:
        raise AssertionError(
            "Temporal client must not connect when replay workflow is unconfigured"
        )

    adapter = TemporalOpsAdapter(
        connection_config=TemporalConnectionConfig(target_host="localhost:7233"),
        replay_workflow_name=wf_name,
        client_connector=_connect,
    )
    res = await adapter.trigger_stage_replay(
        replay_kind="DELIVERY_REPLAY",
        target_id="dlv-1",
        correlation_id="corr-1",
        actor_subject="usr_admin",
        reason="Retry delivery",
    )
    assert res.is_err
    err = res.unwrap_err()
    assert err.code == "REPLAY_WORKFLOW_UNCONFIGURED"
    assert err.category.value == "TRANSIENT"


@pytest.mark.unit
@pytest.mark.parametrize("wf_name", [None, "", "   "])
async def test_temporal_ops_returns_transient_when_sync_workflow_unconfigured(
    wf_name: str | None,
) -> None:
    async def _connect(_cfg: TemporalConnectionConfig) -> Client:
        raise AssertionError("Temporal client must not connect when sync workflow is unconfigured")

    adapter = TemporalOpsAdapter(
        connection_config=TemporalConnectionConfig(target_host="localhost:7233"),
        connection_entity_sync_workflow_name=wf_name,
        client_connector=_connect,
    )
    sched_res = await adapter.upsert_sync_schedule(
        schedule_id="sched-1",
        connection_id="con-1",
        connection_entity_id="ent-1",
        schedule_interval="15m",
    )
    assert sched_res.is_err
    assert sched_res.unwrap_err().code == "CONNECTION_SYNC_WORKFLOW_UNCONFIGURED"
    assert sched_res.unwrap_err().category.value == "TRANSIENT"

    sync_res = await adapter.trigger_connection_entity_sync(
        connection_id="con-1",
        connection_entity_id="ent-1",
        trigger_type="MANUAL",
        correlation_id="corr-1",
    )
    assert sync_res.is_err
    assert sync_res.unwrap_err().code == "CONNECTION_SYNC_WORKFLOW_UNCONFIGURED"
    assert sync_res.unwrap_err().category.value == "TRANSIENT"


@pytest.mark.unit
async def test_temporal_ops_starts_replay_workflow_with_expected_payload() -> None:
    stub = StubTemporalClient()
    adapter = adapter_with_stub(stub)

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
    assert len(stub.started) == 1
    wf_name, arg, _wf_id, queue = stub.started[0]
    assert wf_name == "energy.ReplayWorkflow"
    assert queue == "default"
    assert isinstance(arg, dict)
    assert arg["replay_kind"] == "SLICE_REPLAY"
    assert arg["target_id"] == "ig_slc_1"
    assert arg["payload_override"] == {"meter_serials": ["LG-1001"]}


@pytest.mark.unit
async def test_temporal_ops_start_workflow_failure_returns_unavailable() -> None:
    stub = StubTemporalClient()
    stub.start_exc = RPCError("dead", RPCStatusCode.UNAVAILABLE, b"")
    adapter = adapter_with_stub(stub)

    res = await adapter.trigger_stage_replay(
        replay_kind="DELIVERY_REPLAY",
        target_id="ig_dlv_1",
        correlation_id="corr-1",
        actor_subject="usr_admin",
        reason="Retry delivery",
        artifact_uri="silver/lg/u1.parquet",
        trace_id="trc_1",
    )
    assert res.is_err
    assert res.unwrap_err().code == "TEMPORAL_UNAVAILABLE"
