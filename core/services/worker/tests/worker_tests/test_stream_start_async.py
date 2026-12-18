"""Unit tests for TemporalStreamBridge START_ASYNC mode and chunk bisection."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import cast

import pytest
from temporalio.client import Client
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from pubsub import ConsumerVerdict, ReceivedMessage
from runtime import StreamTriggerSpec
from seedwork import JsonDict
from storage.adapters import ObstoreObjectStorage
from temporal import StreamDispatchMode, WorkflowTaskQueue
from worker.stream_bridge import (
    TemporalStreamBridge,
    build_temporal_async_start_dispatcher,
)

from ._stream_bridge_fakes import (
    _InMemoryRawEventRepo,
    _make_msg,
    _signal_spec,
    _start_async_spec,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_stream_bridge_start_async_dispatches_valid_messages() -> None:
    raw_repo = _InMemoryRawEventRepo()
    started: list[tuple[str, JsonDict]] = []

    async def _start(wf_id: str, payload: JsonDict) -> None:
        started.append((wf_id, payload))

    bridge = TemporalStreamBridge(
        trigger=_start_async_spec(),
        start_workflow=_start,
        raw_event_repo=raw_repo,
    )
    msg = _make_msg(
        json.dumps({"batch_id": "MDM-9", "commands": [{"meter_serial": "M-1"}]}).encode(),
        offset=1,
    )
    bad = _make_msg(b"not-json", offset=2)

    disp = await bridge.handle_batch((msg, bad))
    assert disp.verdict_for(msg) is ConsumerVerdict.ACK
    assert disp.verdict_for(bad) is ConsumerVerdict.REJECT
    assert len(started) == 1
    assert started[0][1]["source_transport"] == "KAFKA"
    assert started[0][1]["raw_event_id"] in raw_repo.events


@pytest.mark.asyncio
@pytest.mark.unit
async def test_stream_bridge_start_async_spills_oversized_payload_to_storage() -> None:
    raw_repo = _InMemoryRawEventRepo()
    storage = ObstoreObjectStorage.from_url("memory://test-cell")
    started: list[tuple[str, JsonDict]] = []

    async def _start(wf_id: str, payload: JsonDict) -> None:
        started.append((wf_id, payload))

    bridge = TemporalStreamBridge(
        trigger=_start_async_spec(),
        start_workflow=_start,
        raw_event_repo=raw_repo,
        object_storage=storage,
    )
    large_payload = json.dumps({"batch_id": "MDM-BIG", "padding": "x" * 120_000}).encode()
    large_msg = _make_msg(large_payload, offset=1)
    disp = await bridge.handle_batch((large_msg,))
    assert disp.verdict_for(large_msg) is ConsumerVerdict.ACK
    bronze_uri = started[0][1]["bronze_uri"]
    assert isinstance(bronze_uri, str)
    stored_res = await storage.get_bytes(bronze_uri)
    assert stored_res.is_ok and stored_res.unwrap() == large_payload


@pytest.mark.asyncio
@pytest.mark.unit
async def test_stream_bridge_start_async_nacks_on_temporal_rpc_error() -> None:
    raw_repo = _InMemoryRawEventRepo()

    async def _failing_start(wf_id: str, payload: JsonDict) -> None:
        _ = (wf_id, payload)
        raise RPCError("unavailable", RPCStatusCode.UNAVAILABLE, b"")

    bridge = TemporalStreamBridge(
        trigger=_start_async_spec(),
        start_workflow=_failing_start,
        raw_event_repo=raw_repo,
    )
    msg = _make_msg(json.dumps({"batch_id": "MDM-ERR"}).encode(), offset=1)
    disp = await bridge.handle_batch((msg,))
    assert disp.verdict_for(msg) is ConsumerVerdict.NACK


@pytest.mark.unit
def test_stream_bridge_validates_required_dependencies_per_dispatch_mode() -> None:
    exec_spec = StreamTriggerSpec(
        trigger_name="sync_trig",
        topic="t1",
        consumer_group="g1",
        workflow_type_name="energy.OutageBatchWorkflow",
        task_queue=WorkflowTaskQueue.CRITICAL,
        dispatch_mode=StreamDispatchMode.EXECUTE_SYNC,
    )
    with pytest.raises(ValueError, match="dispatch_workflow"):
        TemporalStreamBridge(trigger=exec_spec)
    with pytest.raises(ValueError, match="start_workflow"):
        TemporalStreamBridge(trigger=_start_async_spec())
    with pytest.raises(ValueError, match="signal_workflow"):
        TemporalStreamBridge(trigger=_signal_spec())


@pytest.mark.asyncio
@pytest.mark.unit
async def test_stream_bridge_start_async_nacks_oversized_without_object_storage() -> None:
    raw_repo = _InMemoryRawEventRepo()

    async def _start(wf_id: str, payload: JsonDict) -> None:
        _ = (wf_id, payload)

    bridge = TemporalStreamBridge(
        trigger=_start_async_spec(),
        start_workflow=_start,
        raw_event_repo=raw_repo,
    )
    large_msg = _make_msg(json.dumps({"batch_id": "BIG", "pad": "x" * 120_000}).encode())
    disp = await bridge.handle_batch((large_msg,))
    assert disp.verdict_for(large_msg) is ConsumerVerdict.NACK


@pytest.mark.asyncio
@pytest.mark.unit
async def test_temporal_async_start_dispatcher_swallows_already_started() -> None:
    class _FakeClient:
        def __init__(self) -> None:
            self.calls = 0

        async def start_workflow(self, *args: object, **kwargs: object) -> object:
            _ = (args, kwargs)
            self.calls += 1
            if self.calls == 2:
                raise WorkflowAlreadyStartedError("wf-1", "energy.RemoteDisconnectBatchWorkflow")
            return None

    fake = _FakeClient()
    dispatcher = build_temporal_async_start_dispatcher(
        cast("Client", fake),
        _start_async_spec(),
    )
    await dispatcher("wf-1", {"raw_event_id": "ig_raw_1"})
    await dispatcher("wf-1", {"raw_event_id": "ig_raw_1"})
    assert fake.calls == 2


@pytest.mark.asyncio
@pytest.mark.unit
async def test_stream_bridge_start_async_uses_payload_sha256_not_partition_key() -> None:
    raw_repo = _InMemoryRawEventRepo()
    started_ids: list[str] = []

    async def _start(wf_id: str, payload: JsonDict) -> None:
        _ = payload
        started_ids.append(wf_id)

    bridge = TemporalStreamBridge(
        trigger=_start_async_spec(),
        start_workflow=_start,
        raw_event_repo=raw_repo,
    )
    m1 = _make_msg(
        json.dumps({"commands": [{"meter_serial": "M-1"}]}).encode(), offset=1, key="mdm"
    )
    m2 = _make_msg(
        json.dumps({"commands": [{"meter_serial": "M-2"}]}).encode(), offset=2, key="mdm"
    )
    disp = await bridge.handle_batch((m1, m2))
    assert disp.verdict_for(m1) is ConsumerVerdict.ACK
    assert disp.verdict_for(m2) is ConsumerVerdict.ACK
    assert len(started_ids) == 2
    assert started_ids[0] != started_ids[1]


@pytest.mark.asyncio
@pytest.mark.unit
async def test_stream_bridge_start_async_isolates_non_kafka_ack_tokens_with_hashed_s3_keys() -> (
    None
):
    raw_repo = _InMemoryRawEventRepo()
    storage = ObstoreObjectStorage.from_url("memory://amqp-bronze-test")
    started: list[str] = []

    async def _start(wf_id: str, payload: JsonDict) -> None:
        _ = payload
        started.append(wf_id)

    bridge = TemporalStreamBridge(
        trigger=_start_async_spec(),
        start_workflow=_start,
        raw_event_repo=raw_repo,
        object_storage=storage,
    )
    m1 = _make_msg(
        json.dumps({"batch_id": "B-1", "pad": "x" * 120_000}).encode(),
        ack_token="amqp:ch1:../101",
        partition=None,
    )
    m2 = _make_msg(
        json.dumps({"batch_id": "B-2", "pad": "y" * 120_000}).encode(),
        ack_token="amqp:ch1:../102",
        partition=None,
    )
    disp = await bridge.handle_batch((m1, m2))
    assert disp.verdict_for(m1) is ConsumerVerdict.ACK
    assert disp.verdict_for(m2) is ConsumerVerdict.ACK
    assert len(started) == 2
    assert len(raw_repo.events) == 2
    dedup_keys = {ev.external_dedup_key for ev in raw_repo.events.values()}
    assert dedup_keys == {
        "stream:energy.commands.inbound:msg-amqp:ch1:../101",
        "stream:energy.commands.inbound:msg-amqp:ch1:../102",
    }
    for ev in raw_repo.events.values():
        assert ev.bronze_uri is not None
        assert ".." not in ev.bronze_uri


@pytest.mark.asyncio
@pytest.mark.unit
async def test_stream_bridge_start_async_deduplicates_redelivery_by_stable_message_id() -> None:
    raw_repo = _InMemoryRawEventRepo()
    started: list[tuple[str, JsonDict]] = []

    async def _start(wf_id: str, payload: JsonDict) -> None:
        started.append((wf_id, payload))

    bridge = TemporalStreamBridge(
        trigger=_start_async_spec(),
        start_workflow=_start,
        raw_event_repo=raw_repo,
        source_transport="AMQP",
    )
    payload = json.dumps({"batch_id": "MDM-REDELIV"}).encode()
    first = ReceivedMessage(
        topic="energy.commands.inbound",
        ack_token="amqp:delivery-tag-1",
        message_id="stable-msg-42",
        payload_bytes=payload,
        key=None,
        headers={},
        timestamp_utc=datetime(2026, 6, 15, 10, 0, tzinfo=UTC),
    )
    redelivered = ReceivedMessage(
        topic="energy.commands.inbound",
        ack_token="amqp:delivery-tag-99",
        message_id="stable-msg-42",
        payload_bytes=payload,
        key=None,
        headers={},
        timestamp_utc=datetime(2026, 6, 15, 10, 1, tzinfo=UTC),
    )
    disp1 = await bridge.handle_batch((first,))
    disp2 = await bridge.handle_batch((redelivered,))
    assert disp1.verdict_for(first) is ConsumerVerdict.ACK
    assert disp2.verdict_for(redelivered) is ConsumerVerdict.ACK
    assert len(raw_repo.events) == 1
    assert started[0][1]["source_transport"] == "AMQP"
    assert started[0][1]["raw_event_id"] == started[1][1]["raw_event_id"]


@pytest.mark.asyncio
@pytest.mark.unit
async def test_stream_bridge_hashes_overlong_external_dedup_key() -> None:
    raw_repo = _InMemoryRawEventRepo()
    started: list[tuple[str, JsonDict]] = []

    async def _start(wf_id: str, payload: JsonDict) -> None:
        started.append((wf_id, payload))

    bridge = TemporalStreamBridge(
        trigger=_start_async_spec(),
        start_workflow=_start,
        raw_event_repo=raw_repo,
    )
    long_id = "m" * 300
    msg = ReceivedMessage(
        topic="energy.commands.inbound",
        ack_token="amqp:1",
        message_id=long_id,
        payload_bytes=json.dumps({"batch_id": "B-LONG"}).encode(),
        key=None,
        headers={},
        timestamp_utc=datetime(2026, 6, 15, 10, 0, tzinfo=UTC),
    )
    disp = await bridge.handle_batch((msg,))
    assert disp.verdict_for(msg) is ConsumerVerdict.ACK
    saved_ev = next(iter(raw_repo.events.values()))
    assert saved_ev.external_dedup_key is not None
    assert len(saved_ev.external_dedup_key) <= 220
    assert saved_ev.external_dedup_key.startswith("stream:energy.commands.inbound:")
