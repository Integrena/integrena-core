"""Unit tests for Layer-1 TemporalOpsAdapter queries, replay/sync/command dispatch, and client resets."""

from __future__ import annotations

from typing import cast

import pytest
from temporalio.client import Client
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from api.adapters import TemporalOpsAdapter
from temporal import TemporalConnectionConfig

from ._temporal_replay_fakes import StubTemporalClient, StubWorkflowHandle, adapter_with_stub


@pytest.mark.unit
async def test_temporal_ops_query_workflow_returns_json_snapshot() -> None:
    stub = StubTemporalClient()
    stub.handles["wf-active"] = StubWorkflowHandle(
        workflow_id="wf-active",
        query_result={"completed_slices": 5, "total_slices": 10},
    )
    adapter = adapter_with_stub(stub)

    res = await adapter.query_workflow(workflow_id="wf-active", query_name="progress")
    assert res.is_ok
    assert res.unwrap() == {"completed_slices": 5, "total_slices": 10}
    assert stub.handles["wf-active"].queries == ["progress"]

    blank_wf = await adapter.query_workflow(workflow_id="   ", query_name="progress")
    assert blank_wf.is_ok
    assert blank_wf.unwrap() is None

    blank_query = await adapter.query_workflow(workflow_id="wf-active", query_name="  ")
    assert blank_query.is_ok
    assert blank_query.unwrap() is None


@pytest.mark.unit
async def test_temporal_ops_query_workflow_handles_not_found_rejected_unavailable() -> None:
    stub = StubTemporalClient()
    stub.handles["wf-missing"] = StubWorkflowHandle(
        workflow_id="wf-missing",
        query_exc=RPCError("not found", RPCStatusCode.NOT_FOUND, b""),
    )
    stub.handles["wf-bad-query"] = StubWorkflowHandle(
        workflow_id="wf-bad-query",
        query_exc=RPCError("unknown query", RPCStatusCode.INVALID_ARGUMENT, b""),
    )
    stub.handles["wf-down"] = StubWorkflowHandle(
        workflow_id="wf-down",
        query_exc=RPCError("unavailable", RPCStatusCode.UNAVAILABLE, b""),
    )
    connect_calls = 0

    async def _connect(_cfg: TemporalConnectionConfig) -> Client:
        nonlocal connect_calls
        connect_calls += 1
        return cast("Client", stub)

    adapter = TemporalOpsAdapter(
        connection_config=TemporalConnectionConfig(target_host="localhost:7233"),
        client_connector=_connect,
    )

    missing_res = await adapter.query_workflow(workflow_id="wf-missing", query_name="progress")
    assert missing_res.is_ok
    assert missing_res.unwrap() is None

    rejected_res = await adapter.query_workflow(workflow_id="wf-bad-query", query_name="bad")
    assert rejected_res.is_err
    assert rejected_res.unwrap_err().code == "TEMPORAL_QUERY_REJECTED"
    assert connect_calls == 1

    down_res = await adapter.query_workflow(workflow_id="wf-down", query_name="progress")
    assert down_res.is_err
    assert down_res.unwrap_err().code == "TEMPORAL_UNAVAILABLE"

    # Transient transport failure resets cached client so next call reconnects
    again = await adapter.query_workflow(workflow_id="wf-missing", query_name="progress")
    assert again.is_ok
    assert connect_calls == 2
    await adapter.aclose()


@pytest.mark.unit
async def test_temporal_ops_connect_failure_returns_unavailable() -> None:
    async def _fail_connect(_cfg: TemporalConnectionConfig) -> Client:
        raise OSError("Connection refused")

    adapter = TemporalOpsAdapter(
        connection_config=TemporalConnectionConfig(target_host="localhost:7233"),
        replay_workflow_name="platform.ReplayWorkflow",
        client_connector=_fail_connect,
    )
    res = await adapter.trigger_stage_replay(
        replay_kind="STAGE_1_BRONZE_RAW",
        target_id="ig_bat_1",
        correlation_id="corr-1",
        actor_subject="usr_admin",
        reason="Reprocess batch",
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

    sync_res = await adapter.trigger_connection_entity_sync(
        connection_id="con-1",
        connection_entity_id="ent-1",
        trigger_type="MANUAL",
        correlation_id="corr-1",
    )
    assert sync_res.is_err
    assert sync_res.unwrap_err().code == "CONNECTION_SYNC_WORKFLOW_UNCONFIGURED"


@pytest.mark.unit
async def test_temporal_ops_starts_stage_replay_with_expected_payload() -> None:
    stub = StubTemporalClient()
    adapter = adapter_with_stub(stub)

    res = await adapter.trigger_stage_replay(
        replay_kind="DELIVERY_REPLAY",
        target_id="ig_dlv_1",
        correlation_id="corr-1",
        actor_subject="usr_admin",
        reason="Retry downstream timeout",
        artifact_uri="silver/lg/u1.parquet",
        trace_id="trc_1",
        payload_override={"batch": "override"},
    )
    assert res.is_ok
    assert res.unwrap().startswith("replay:delivery_replay:ig_dlv_1:")
    assert len(stub.started) == 1
    wf_name, arg, _wf_id, queue = stub.started[0]
    assert wf_name == "platform.ReplayWorkflow"
    assert queue == "default"
    assert isinstance(arg, dict)
    assert arg["replay_kind"] == "DELIVERY_REPLAY"
    assert arg["target_id"] == "ig_dlv_1"
    assert arg["artifact_uri"] == "silver/lg/u1.parquet"
    assert arg["payload_override"] == {"batch": "override"}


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
    )
    assert res.is_err
    assert res.unwrap_err().code == "TEMPORAL_UNAVAILABLE"


@pytest.mark.unit
async def test_temporal_ops_triggers_connection_entity_sync_workflow() -> None:
    stub = StubTemporalClient()
    adapter = adapter_with_stub(stub)

    res = await adapter.trigger_connection_entity_sync(
        connection_id="ig_con_1",
        connection_entity_id="ig_ent_1",
        trigger_type="MANUAL",
        correlation_id="corr-sync-1",
        sync_run_id="ig_run_1",
        sync_strategy="INCREMENTAL",
    )
    assert res.is_ok
    assert res.unwrap().startswith("sync:ig_con_1:ig_ent_1:")
    wf_name, payload, _wf_id, queue = stub.started[0]
    assert wf_name == "platform.ConnectionEntitySyncWorkflow"
    assert queue == "default"
    assert isinstance(payload, dict)
    assert payload["sync_run_id"] == "ig_run_1"
    assert payload["sync_strategy"] == "INCREMENTAL"


@pytest.mark.unit
async def test_temporal_ops_start_command_workflow_is_idempotent_on_duplicate() -> None:
    stub = StubTemporalClient()
    adapter = adapter_with_stub(stub)

    started = await adapter.start_command_workflow(
        workflow_type="platform.CommandWorkflow",
        workflow_id="cmd:batch-1",
        payload={"batch_id": "batch-1"},
        task_queue="commands",
    )
    assert started.is_ok
    assert started.unwrap() == "cmd:batch-1"
    assert stub.started[0] == (
        "platform.CommandWorkflow",
        {"batch_id": "batch-1"},
        "cmd:batch-1",
        "commands",
    )

    stub.start_exc = WorkflowAlreadyStartedError("cmd:batch-1", "platform.CommandWorkflow")
    dup = await adapter.start_command_workflow(
        workflow_type="platform.CommandWorkflow",
        workflow_id="cmd:batch-1",
        payload={"batch_id": "batch-1"},
    )
    assert dup.is_ok
    assert dup.unwrap() == "cmd:batch-1"


@pytest.mark.unit
async def test_temporal_ops_signal_command_workflow_handles_active_closed_unavailable() -> None:
    stub = StubTemporalClient()
    stub.handles["cmd-closed"] = StubWorkflowHandle(
        workflow_id="cmd-closed",
        signal_exc=RPCError("already closed", RPCStatusCode.NOT_FOUND, b""),
    )
    stub.handles["cmd-down"] = StubWorkflowHandle(
        workflow_id="cmd-down",
        signal_exc=RPCError("server down", RPCStatusCode.UNAVAILABLE, b""),
    )
    adapter = adapter_with_stub(stub)

    ok_res = await adapter.signal_command_workflow(
        workflow_id="cmd-open",
        signal_name="command_result",
        payload={"status": "SUCCEEDED"},
    )
    assert ok_res.is_ok
    assert ok_res.unwrap() is True
    assert stub.handles["cmd-open"].signals == [("command_result", {"status": "SUCCEEDED"})]

    closed_res = await adapter.signal_command_workflow(
        workflow_id="cmd-closed",
        signal_name="command_result",
        payload={"status": "SUCCEEDED"},
    )
    assert closed_res.is_ok
    assert closed_res.unwrap() is False

    err_res = await adapter.signal_command_workflow(
        workflow_id="cmd-down",
        signal_name="command_result",
        payload={"status": "SUCCEEDED"},
    )
    assert err_res.is_err
    assert err_res.unwrap_err().code == "TEMPORAL_SIGNAL_COMMAND_FAILED"
