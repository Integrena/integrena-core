"""Unit tests for TemporalStreamBridge multi-tenant partitioning and DLQ rejections."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from datetime import UTC, datetime
from types import MappingProxyType

import pytest

from pubsub import BatchDisposition, ConsumerVerdict, ReceivedMessage
from runtime import StreamTriggerSpec
from sharding.application.workflow_scope import PrefixTenantWorkflowScope
from sharding.domain.context import TenantContext, bound_tenant_context, require_tenant_context
from temporal import (
    StreamBatchWorkflowInput,
    StreamBatchWorkflowOutcome,
    StreamDispatchMode,
    StreamMessageCoordinateDto,
    WorkflowTaskQueue,
)
from worker.stream_bridge import TemporalStreamBridge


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
