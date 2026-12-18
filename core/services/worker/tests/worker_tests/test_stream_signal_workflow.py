"""Unit tests for TemporalStreamBridge SIGNAL_WORKFLOW mode and correlation resolver."""

from __future__ import annotations

import json
from typing import cast

import pytest
from temporalio.client import Client
from temporalio.service import RPCError, RPCStatusCode

from pubsub import ConsumerVerdict
from runtime import StreamTriggerSpec
from seedwork import DomainError, JsonDict, Result, TransientError
from storage.adapters import ObstoreObjectStorage
from temporal import StreamDispatchMode, StreamSignalTarget, WorkflowTaskQueue
from worker.stream_bridge import (
    TemporalStreamBridge,
    build_temporal_signal_dispatcher,
)

from ._stream_bridge_fakes import (
    _async_true,
    _FakeCorrelationResolver,
    _InMemoryRawEventRepo,
    _make_msg,
    _signal_spec,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_stream_bridge_signal_workflow_delivers_signal_to_active_target() -> None:
    raw_repo = _InMemoryRawEventRepo()
    resolver = _FakeCorrelationResolver(
        {"ig_cmd_1": StreamSignalTarget(workflow_id="wf-batch-1", record_id="ig_cmd_1")}
    )
    signalled: list[tuple[str, str, JsonDict]] = []

    async def _signal(wf_id: str, sig_name: str, payload: JsonDict) -> bool:
        signalled.append((wf_id, sig_name, payload))
        return True

    bridge = TemporalStreamBridge(
        trigger=_signal_spec(),
        signal_workflow=_signal,
        raw_event_repo=raw_repo,
        correlation_resolver=resolver,
    )
    msg = _make_msg(json.dumps({"command_id": "ig_cmd_1", "status": "SUCCEEDED"}).encode())
    disp = await bridge.handle_batch((msg,))
    assert disp.verdict_for(msg) is ConsumerVerdict.ACK
    assert len(signalled) == 1
    assert signalled[0][0] == "wf-batch-1"
    assert signalled[0][1] == "hes_command_result"
    assert signalled[0][2]["correlation_key"] == "ig_cmd_1"


@pytest.mark.asyncio
@pytest.mark.unit
async def test_stream_bridge_signal_workflow_records_late_callback_when_closed() -> None:
    raw_repo = _InMemoryRawEventRepo()
    resolver = _FakeCorrelationResolver(
        {
            "ig_cmd_term": StreamSignalTarget(
                workflow_id="wf-term",
                record_id="ig_cmd_term",
                is_terminal=True,
            ),
            "ig_cmd_race": StreamSignalTarget(
                workflow_id="wf-race",
                record_id="ig_cmd_race",
                is_terminal=False,
            ),
        }
    )

    async def _closed_signal(wf_id: str, sig_name: str, payload: JsonDict) -> bool:
        _ = (wf_id, sig_name, payload)
        return False

    bridge = TemporalStreamBridge(
        trigger=_signal_spec(),
        signal_workflow=_closed_signal,
        raw_event_repo=raw_repo,
        correlation_resolver=resolver,
    )
    m1 = _make_msg(
        json.dumps({"command_id": "ig_cmd_term", "status": "SUCCEEDED"}).encode(), offset=1
    )
    m2 = _make_msg(
        json.dumps({"command_id": "ig_cmd_race", "status": "SUCCEEDED"}).encode(), offset=2
    )
    m3 = _make_msg(json.dumps({"command_id": "ig_cmd_unknown"}).encode(), offset=3)
    m4 = _make_msg(json.dumps({"status": "NO_KEY"}).encode(), offset=4)

    disp = await bridge.handle_batch((m1, m2, m3, m4))
    assert disp.verdict_for(m1) is ConsumerVerdict.ACK
    assert disp.verdict_for(m2) is ConsumerVerdict.ACK
    assert disp.verdict_for(m3) is ConsumerVerdict.REJECT
    assert disp.verdict_for(m4) is ConsumerVerdict.REJECT
    assert [rec_id for rec_id, _ in resolver.late_signals] == ["ig_cmd_term", "ig_cmd_race"]


@pytest.mark.asyncio
@pytest.mark.unit
async def test_stream_bridge_signal_workflow_rejects_malformed_json() -> None:
    raw_repo = _InMemoryRawEventRepo()
    resolver = _FakeCorrelationResolver({})

    async def _signal(wf_id: str, sig_name: str, payload: JsonDict) -> bool:
        _ = (wf_id, sig_name, payload)
        return True

    bridge = TemporalStreamBridge(
        trigger=_signal_spec(),
        signal_workflow=_signal,
        raw_event_repo=raw_repo,
        correlation_resolver=resolver,
    )
    bad = _make_msg(b"{bad")
    disp = await bridge.handle_batch((bad,))
    assert disp.verdict_for(bad) is ConsumerVerdict.REJECT


@pytest.mark.asyncio
@pytest.mark.unit
async def test_stream_bridge_signal_workflow_nacks_on_rpc_error() -> None:
    raw_repo = _InMemoryRawEventRepo()
    resolver = _FakeCorrelationResolver(
        {"ig_cmd_1": StreamSignalTarget(workflow_id="wf-1", record_id="ig_cmd_1")}
    )

    async def _failing_signal(wf_id: str, sig_name: str, payload: JsonDict) -> bool:
        _ = (wf_id, sig_name, payload)
        raise RPCError("unavailable", RPCStatusCode.UNAVAILABLE, b"")

    bridge = TemporalStreamBridge(
        trigger=_signal_spec(),
        signal_workflow=_failing_signal,
        raw_event_repo=raw_repo,
        correlation_resolver=resolver,
    )
    msg = _make_msg(json.dumps({"command_id": "ig_cmd_1", "status": "SUCCEEDED"}).encode())
    disp = await bridge.handle_batch((msg,))
    assert disp.verdict_for(msg) is ConsumerVerdict.NACK


@pytest.mark.asyncio
@pytest.mark.unit
async def test_temporal_signal_dispatcher_maps_not_found_to_false() -> None:
    class _FakeHandle:
        def __init__(self, mode: str) -> None:
            self._mode = mode

        async def signal(self, signal_name: str, payload: JsonDict) -> None:
            _ = (signal_name, payload)
            if self._mode == "not_found":
                raise RPCError("missing", RPCStatusCode.NOT_FOUND, b"")
            if self._mode == "unavailable":
                raise RPCError("down", RPCStatusCode.UNAVAILABLE, b"")

    class _FakeClient:
        def get_workflow_handle(self, workflow_id: str) -> _FakeHandle:
            return _FakeHandle(workflow_id)

    dispatcher = build_temporal_signal_dispatcher(cast("Client", _FakeClient()))
    assert await dispatcher("ok", "hes_command_result", {"k": "v"}) is True
    assert await dispatcher("not_found", "hes_command_result", {"k": "v"}) is False
    with pytest.raises(RPCError):
        await dispatcher("unavailable", "hes_command_result", {"k": "v"})


@pytest.mark.asyncio
@pytest.mark.unit
async def test_stream_bridge_signal_uses_fallback_correlation_path() -> None:
    raw_repo = _InMemoryRawEventRepo()
    signaled: list[tuple[str, str, JsonDict]] = []
    resolver = _FakeCorrelationResolver(
        {
            "hes-cmd-77": StreamSignalTarget(
                workflow_id="wf-fallback", record_id="ig_cmd_77", is_terminal=False
            )
        }
    )

    async def _signal(wf_id: str, sig: str, payload: JsonDict) -> bool:
        signaled.append((wf_id, sig, payload))
        return True

    spec = StreamTriggerSpec(
        trigger_name="hes_command_responses",
        topic="energy.hes.command_responses",
        consumer_group="g-hes",
        workflow_type_name="energy.RemoteDisconnectBatchWorkflow",
        task_queue=WorkflowTaskQueue.DEFAULT,
        dispatch_mode=StreamDispatchMode.SIGNAL_WORKFLOW,
        signal_name="hes_command_result",
        correlation_key_path="command_id",
        fallback_correlation_key_paths=("hes_command_id",),
    )
    bridge = TemporalStreamBridge(
        trigger=spec,
        signal_workflow=_signal,
        raw_event_repo=raw_repo,
        correlation_resolver=resolver,
    )
    msg = _make_msg(json.dumps({"hes_command_id": "hes-cmd-77", "status": "SUCCEEDED"}).encode())
    disp = await bridge.handle_batch((msg,))
    assert disp.verdict_for(msg) is ConsumerVerdict.ACK
    assert len(signaled) == 1
    assert signaled[0][0] == "wf-fallback"


@pytest.mark.asyncio
@pytest.mark.unit
async def test_stream_bridge_signal_nacks_on_resolver_transient_error() -> None:
    class _TransientResolver:
        async def resolve_signal_target(
            self, *, correlation_key: str, payload: JsonDict
        ) -> Result[StreamSignalTarget | None, DomainError]:
            _ = (correlation_key, payload)
            return Result.fail(
                TransientError(
                    code="DB_UNAVAILABLE",
                    message="Transient DB failure",
                    remediation_hint="Retry.",
                )
            )

        async def record_late_signal(
            self, *, record_id: str, payload: JsonDict
        ) -> Result[None, DomainError]:
            _ = (record_id, payload)
            return Result.ok(None)

    bridge = TemporalStreamBridge(
        trigger=_signal_spec(),
        signal_workflow=lambda *_args: _async_true(),
        raw_event_repo=_InMemoryRawEventRepo(),
        correlation_resolver=_TransientResolver(),
    )
    msg = _make_msg(json.dumps({"command_id": "ig_cmd_1"}).encode())
    disp = await bridge.handle_batch((msg,))
    assert disp.verdict_for(msg) is ConsumerVerdict.NACK


@pytest.mark.unit
@pytest.mark.asyncio
async def test_stream_bridge_signal_late_callback_spills_to_claim_check_reference() -> None:
    raw_repo = _InMemoryRawEventRepo()
    storage = ObstoreObjectStorage.from_url("memory://late-claim-check")
    resolver = _FakeCorrelationResolver(
        {
            "ig_cmd_big": StreamSignalTarget(
                workflow_id="wf-term-big",
                record_id="ig_cmd_big",
                is_terminal=True,
            )
        }
    )
    bridge = TemporalStreamBridge(
        trigger=_signal_spec(),
        signal_workflow=lambda *_args: _async_true(),
        raw_event_repo=raw_repo,
        object_storage=storage,
        correlation_resolver=resolver,
    )
    large_msg = _make_msg(
        json.dumps({"command_id": "ig_cmd_big", "padding": "x" * 120_000}).encode(),
        offset=1,
    )
    disp = await bridge.handle_batch((large_msg,))
    assert disp.verdict_for(large_msg) is ConsumerVerdict.ACK
    assert len(resolver.late_signals) == 1
    rec_id, late_payload = resolver.late_signals[0]
    assert rec_id == "ig_cmd_big"
    assert "bronze_uri" in late_payload
    assert "padding" not in late_payload


@pytest.mark.asyncio
@pytest.mark.unit
async def test_stream_bridge_signal_partial_batch_nack_preserves_earlier_acks() -> None:
    raw_repo = _InMemoryRawEventRepo()
    resolver = _FakeCorrelationResolver(
        {
            "ig_cmd_1": StreamSignalTarget(workflow_id="wf-1", record_id="ig_cmd_1"),
            "ig_cmd_2": StreamSignalTarget(workflow_id="wf-2", record_id="ig_cmd_2"),
        }
    )

    async def _signal(wf_id: str, sig_name: str, payload: JsonDict) -> bool:
        _ = (sig_name, payload)
        if wf_id == "wf-2":
            raise RPCError("unavailable", RPCStatusCode.UNAVAILABLE, b"")
        return True

    bridge = TemporalStreamBridge(
        trigger=_signal_spec(),
        signal_workflow=_signal,
        raw_event_repo=raw_repo,
        correlation_resolver=resolver,
    )
    m1 = _make_msg(json.dumps({"command_id": "ig_cmd_1", "status": "SUCCEEDED"}).encode(), offset=1)
    m2 = _make_msg(json.dumps({"command_id": "ig_cmd_2", "status": "SUCCEEDED"}).encode(), offset=2)
    disp = await bridge.handle_batch((m1, m2))
    assert disp.verdict_for(m1) is ConsumerVerdict.ACK
    assert disp.verdict_for(m2) is ConsumerVerdict.NACK
