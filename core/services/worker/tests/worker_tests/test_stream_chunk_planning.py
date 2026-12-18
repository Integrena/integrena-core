"""Unit tests for deterministic stream chunk planning and recursive bisection."""

from __future__ import annotations

import json

import pytest

from audit import RawEventAudit
from pubsub import ConsumerVerdict
from runtime import StreamTriggerSpec
from temporal import StreamDispatchMode, WorkflowTaskQueue
from worker.stream_bridge import (
    TemporalStreamBridge,
    _deterministic_batch_id,
    plan_stream_batch_chunks,
)

from ._stream_bridge_fakes import _async_none, _InMemoryRawEventRepo, _make_msg, _start_async_spec


@pytest.mark.asyncio
@pytest.mark.unit
async def test_stream_bridge_persist_raw_event_db_outage_nacks_cleanly() -> None:
    class _DbErrorRawRepo(_InMemoryRawEventRepo):
        async def get_by_dedup_key(
            self,
            *,
            source_system: str,
            event_type: str,
            external_dedup_key: str,
        ) -> RawEventAudit | None:
            _ = (source_system, event_type, external_dedup_key)
            raise ConnectionError("pg down")

    bridge = TemporalStreamBridge(
        trigger=_start_async_spec(),
        start_workflow=lambda *_args: _async_none(),
        raw_event_repo=_DbErrorRawRepo(),
    )
    msg = _make_msg(json.dumps({"batch_id": "MDM-DB-ERR"}).encode(), offset=1)
    disp = await bridge.handle_batch((msg,))
    assert disp.verdict_for(msg) is ConsumerVerdict.NACK


@pytest.mark.unit
def test_deterministic_batch_id_is_partition_order_independent() -> None:
    m_a = _make_msg(b'{"a":1}', ack_token="amqp:1,2", partition=None)
    m_b = _make_msg(b'{"b":2}', ack_token="amqp:3", partition=None)
    assert _deterministic_batch_id("trig", (m_a, m_b)) == _deterministic_batch_id(
        "trig", (m_b, m_a)
    )


@pytest.mark.unit
def test_deterministic_batch_id_prevents_comma_concatenation_collision() -> None:
    m_a = _make_msg(b'{"a":1}', ack_token="amqp:1,2", partition=None)
    m_b = _make_msg(b'{"b":2}', ack_token="amqp:3", partition=None)
    m_c = _make_msg(b'{"a":1}', ack_token="amqp:1", partition=None)
    m_d = _make_msg(b'{"b":2}', ack_token="2,amqp:3", partition=None)
    assert _deterministic_batch_id("trig", (m_a, m_b)) != _deterministic_batch_id(
        "trig", (m_c, m_d)
    )


@pytest.mark.unit
def test_plan_stream_batch_chunks_bisects_when_wire_size_exceeds_limit() -> None:
    spec = StreamTriggerSpec(
        trigger_name="outages",
        topic="energy.outages.realtime",
        consumer_group="g-out",
        workflow_type_name="energy.OutageBatchWorkflow",
        task_queue=WorkflowTaskQueue.CRITICAL,
        dispatch_mode=StreamDispatchMode.EXECUTE_SYNC,
    )
    # Tight limit where 2 small messages fit the rough estimate together, or trigger exact check
    msgs = [
        _make_msg(b'{"id":' + str(i).encode() + b',"d":"' + (b"a" * 90) + b'"}', offset=i)
        for i in range(4)
    ]
    plan = plan_stream_batch_chunks(spec, msgs, max_chunk_wire_bytes=700)
    assert plan.oversized_coordinates == ()
    assert sum(len(c.messages) for c in plan.chunks) == 4
    assert len(plan.chunks) >= 2


@pytest.mark.unit
def test_plan_stream_batch_chunks_recursively_bisects_tight_protobuf_ceiling() -> None:
    spec = StreamTriggerSpec(
        trigger_name="outages",
        topic="energy.outages.realtime",
        consumer_group="g-out",
        workflow_type_name="energy.OutageBatchWorkflow",
        task_queue=WorkflowTaskQueue.CRITICAL,
        dispatch_mode=StreamDispatchMode.EXECUTE_SYNC,
    )
    # JSON-escaped quotes double key wire size vs rough estimate, exercising exact protobuf bisection
    escaped_key = '"' * 180
    msgs = [_make_msg(b"a", offset=i, key=escaped_key) for i in range(2)]
    plan = plan_stream_batch_chunks(spec, msgs, max_chunk_wire_bytes=1030)
    assert plan.oversized_coordinates == ()
    assert sum(len(c.messages) for c in plan.chunks) == 2
    assert len(plan.chunks) == 2

    # Single message with heavily JSON-escaped key passes rough estimate but exceeds exact protobuf size
    single_escaped = _make_msg(b"a", offset=9, key='"' * 400)
    oversized_plan = plan_stream_batch_chunks(spec, [single_escaped], max_chunk_wire_bytes=890)
    assert oversized_plan.chunks == ()
    assert len(oversized_plan.oversized_coordinates) == 1
    assert oversized_plan.oversized_coordinates[0].ack_token == single_escaped.ack_token
