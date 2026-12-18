"""Unit tests for TemporalStreamBridge multi-tenant partitioning and DLQ rejections."""

from __future__ import annotations

import contextlib
import json
from collections.abc import Iterator
from datetime import UTC, datetime
from types import MappingProxyType

import pytest

from config import RuntimeSettings
from pubsub import BatchDisposition, ConsumerVerdict, ReceivedMessage
from runtime import StreamTriggerSpec
from seedwork import JsonDict
from sharding.application.workflow_scope import PrefixTenantWorkflowScope
from sharding.domain.context import TenantContext, bound_tenant_context, require_tenant_context
from temporal import (
    StreamBatchWorkflowInput,
    StreamBatchWorkflowOutcome,
    StreamDispatchMode,
    StreamMessageCoordinateDto,
    StreamSignalTarget,
    WorkflowTaskQueue,
)
from worker.stream_bridge import TemporalStreamBridge
from worker.stream_tenancy import (
    build_standalone_stream_tenancy_bundle,
    merge_batch_dispositions,
    resolve_scoped_workflow_id,
)

from ._stream_bridge_fakes import _FakeCorrelationResolver, _InMemoryRawEventRepo, _signal_spec


def _make_message(
    *,
    ack_token: str,
    tenant_id: str | None,
    payload_bytes: bytes = b"{}",
    header_name: str = "x-integrena-tenant-id",
) -> ReceivedMessage:
    headers = {header_name: tenant_id} if tenant_id is not None else {}
    return ReceivedMessage(
        topic="telemetry.ingested",
        ack_token=ack_token,
        key="k-1",
        payload_bytes=payload_bytes,
        headers=MappingProxyType(headers),
        timestamp_utc=datetime(2026, 1, 1, tzinfo=UTC),
        message_id=f"msg-{ack_token}",
        partition=0,
        offset=1,
    )


@contextlib.contextmanager
def _bind_scope(tenant_id: str) -> Iterator[None]:
    with bound_tenant_context(TenantContext(tenant_id=tenant_id, app_slug="platform")):
        yield


@pytest.mark.unit
async def test_stream_bridge_partitions_mixed_tenant_batch_disposition() -> None:
    trigger = StreamTriggerSpec(
        trigger_name="telemetry_ingest",
        topic="telemetry.ingested",
        consumer_group="cg-telemetry",
        workflow_type_name="energy.TelemetryWorkflow",
        task_queue=WorkflowTaskQueue.CRITICAL,
        dispatch_mode=StreamDispatchMode.EXECUTE_SYNC,
    )
    observed: list[tuple[str, tuple[str, ...]]] = []

    async def _dispatch(batch: StreamBatchWorkflowInput) -> StreamBatchWorkflowOutcome:
        ctx = require_tenant_context().unwrap()
        observed.append((ctx.tenant_id, tuple(m.ack_token for m in batch.messages)))
        if ctx.tenant_id == "tenant-b":
            return StreamBatchWorkflowOutcome(
                received_count=len(batch.messages),
                processed_count=0,
                rejected_coordinates=(
                    StreamMessageCoordinateDto(ack_token=batch.messages[0].ack_token),
                ),
            )
        return StreamBatchWorkflowOutcome(
            received_count=len(batch.messages),
            processed_count=len(batch.messages),
        )

    bridge = TemporalStreamBridge(
        trigger=trigger,
        dispatch_workflow=_dispatch,
        bound_tenant_scope=_bind_scope,
        workflow_scope=PrefixTenantWorkflowScope(),
    )
    messages = (
        _make_message(ack_token="tok-a1", tenant_id="tenant-a"),
        _make_message(ack_token="tok-missing", tenant_id=None),
        _make_message(ack_token="tok-bad", tenant_id="bad:colon"),
        _make_message(
            ack_token="tok-b1", tenant_id="tenant-b", header_name="X-Integrena-Tenant-Id"
        ),
        _make_message(ack_token="tok-a2", tenant_id="tenant-a"),
    )

    disp: BatchDisposition = await bridge.handle_batch(messages)
    assert observed == [
        ("tenant-a", ("tok-a1", "tok-a2")),
        ("tenant-b", ("tok-b1",)),
    ]
    assert disp.verdict_for(messages[0]) is ConsumerVerdict.ACK
    assert disp.verdict_for(messages[1]) is ConsumerVerdict.REJECT
    assert disp.verdict_for(messages[2]) is ConsumerVerdict.REJECT
    assert disp.verdict_for(messages[3]) is ConsumerVerdict.REJECT
    assert disp.verdict_for(messages[4]) is ConsumerVerdict.ACK


@pytest.mark.unit
async def test_stream_bridge_isolates_nack_to_failing_tenant_group() -> None:
    trigger = StreamTriggerSpec(
        trigger_name="cmd_trigger",
        topic="cmd.topic",
        consumer_group="cg-cmd",
        workflow_type_name="energy.CmdWorkflow",
        task_queue=WorkflowTaskQueue.CRITICAL,
        dispatch_mode=StreamDispatchMode.EXECUTE_SYNC,
    )

    async def _dispatch(batch: StreamBatchWorkflowInput) -> StreamBatchWorkflowOutcome:
        ctx = require_tenant_context().unwrap()
        if ctx.tenant_id == "tenant-fail":
            return StreamBatchWorkflowOutcome(
                received_count=1, nack_batch=True, failure_reason="db"
            )
        return StreamBatchWorkflowOutcome(received_count=1, processed_count=1)

    bridge = TemporalStreamBridge(
        trigger=trigger,
        dispatch_workflow=_dispatch,
        bound_tenant_scope=_bind_scope,
        workflow_scope=PrefixTenantWorkflowScope(),
    )
    msgs = (
        _make_message(ack_token="tok-ok", tenant_id="tenant-ok"),
        _make_message(ack_token="tok-fail", tenant_id="tenant-fail"),
    )
    disp = await bridge.handle_batch(msgs)
    assert disp.verdict_for(msgs[0]) is ConsumerVerdict.ACK
    assert disp.verdict_for(msgs[1]) is ConsumerVerdict.NACK


@pytest.mark.unit
def test_stream_tenancy_merge_dispositions_and_scope_helpers() -> None:
    msg = _make_message(ack_token="t1", tenant_id="tenant-a")
    empty_disp = merge_batch_dispositions((), {}, ())
    assert empty_disp.default_verdict is ConsumerVerdict.ACK
    all_ack = merge_batch_dispositions((msg,), {}, (((msg,), BatchDisposition.ack_all()),))
    assert all_ack.verdict_for(msg) is ConsumerVerdict.ACK
    all_nack = merge_batch_dispositions((msg,), {}, (((msg,), BatchDisposition.nack_all()),))
    assert all_nack.verdict_for(msg) is ConsumerVerdict.NACK
    all_reject = merge_batch_dispositions((msg,), {"t1": ConsumerVerdict.REJECT}, ())
    assert all_reject.verdict_for(msg) is ConsumerVerdict.REJECT

    assert resolve_scoped_workflow_id("cmd-1", workflow_scope=None, trigger_name="t") == "cmd-1"
    scope = PrefixTenantWorkflowScope()
    with bound_tenant_context(TenantContext(tenant_id="tenant-a", app_slug="platform")):
        assert (
            resolve_scoped_workflow_id("cmd-1", workflow_scope=scope, trigger_name="t")
            == "tenant-a:cmd-1"
        )
        assert (
            resolve_scoped_workflow_id("tenant-b:cmd-1", workflow_scope=scope, trigger_name="t")
            is None
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_build_standalone_stream_tenancy_bundle_wires_and_closes_cleanly() -> None:
    bundle = build_standalone_stream_tenancy_bundle(
        RuntimeSettings.from_env(
            {
                "INTEGRENA_ENV": "local",
                "INTEGRENA_TENANCY_MODE": "multi_tenant",
                "INTEGRENA_DATABASE_URL": "postgresql+asyncpg://u:p@localhost:5432/db",
                "INTEGRENA_CONTROL_PLANE_DATABASE_URL": "postgresql+asyncpg://u:p@localhost:5432/cp",
            }
        )
    )
    try:
        assert bundle.workflow_scope is not None
        assert bundle.bound_tenant_scope is not None
        assert len(bundle.temporal_client_interceptors) == 1
    finally:
        for _, close_fn in reversed(bundle.closers):
            await close_fn()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_stream_bridge_signal_and_start_async_enforce_workflow_scope() -> None:
    raw_repo = _InMemoryRawEventRepo()
    resolver = _FakeCorrelationResolver(
        {
            "cmd-ok": StreamSignalTarget(workflow_id="wf-target-1", record_id="rec-1"),
            "cmd-cross": StreamSignalTarget(workflow_id="other:wf-2", record_id="rec-2"),
        }
    )
    signalled: list[str] = []

    async def _signal(wf_id: str, sig_name: str, payload: JsonDict) -> bool:
        _ = (sig_name, payload)
        signalled.append(wf_id)
        return True

    signal_bridge = TemporalStreamBridge(
        trigger=_signal_spec(),
        signal_workflow=_signal,
        raw_event_repo=raw_repo,
        correlation_resolver=resolver,
        bound_tenant_scope=_bind_scope,
        workflow_scope=PrefixTenantWorkflowScope(),
    )
    m_ok = _make_message(
        ack_token="sig-ok",
        tenant_id="tenant-a",
        payload_bytes=json.dumps({"command_id": "cmd-ok"}).encode(),
    )
    m_cross = _make_message(
        ack_token="sig-cross",
        tenant_id="tenant-a",
        payload_bytes=json.dumps({"command_id": "cmd-cross"}).encode(),
    )
    sig_disp = await signal_bridge.handle_batch((m_ok, m_cross))
    assert signalled == ["tenant-a:wf-target-1"]
    assert sig_disp.verdict_for(m_ok) is ConsumerVerdict.ACK
    assert sig_disp.verdict_for(m_cross) is ConsumerVerdict.REJECT

    started: list[str] = []

    async def _start(wf_id: str, payload: JsonDict) -> None:
        _ = payload
        started.append(wf_id)

    async_trigger = StreamTriggerSpec(
        trigger_name="cmd_async",
        topic="cmd.events",
        consumer_group="cg-async",
        workflow_type_name="energy.CmdWorkflow",
        task_queue=WorkflowTaskQueue.DEFAULT,
        dispatch_mode=StreamDispatchMode.START_ASYNC,
    )
    start_bridge = TemporalStreamBridge(
        trigger=async_trigger,
        start_workflow=_start,
        raw_event_repo=raw_repo,
        bound_tenant_scope=_bind_scope,
        workflow_scope=PrefixTenantWorkflowScope(),
    )
    m_start = _make_message(
        ack_token="st-1",
        tenant_id="tenant-a",
        payload_bytes=json.dumps({"event_id": "evt-1", "policy_key": "fast"}).encode(),
    )
    start_disp = await start_bridge.handle_batch((m_start,))
    assert start_disp.verdict_for(m_start) is ConsumerVerdict.ACK
    assert len(started) == 1 and started[0].startswith("tenant-a:cmd-cmd_async-")
