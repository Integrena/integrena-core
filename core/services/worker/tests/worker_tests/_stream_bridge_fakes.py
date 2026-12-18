"""Shared fake repositories, resolvers, and message builders for stream bridge tests."""

from __future__ import annotations

from datetime import UTC, datetime

from audit import RawEventAudit
from pubsub import ReceivedMessage
from runtime import StreamTriggerSpec
from seedwork import DomainError, JsonDict, Result
from temporal import StreamDispatchMode, StreamSignalTarget, WorkflowTaskQueue


class _DummyWf:
    pass


class _InMemoryRawEventRepo:
    def __init__(self) -> None:
        self.events: dict[str, RawEventAudit] = {}

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return self.events.get(event_id)

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        for ev in self.events.values():
            if ev.payload_sha256 == payload_sha256:
                return ev
        return None

    async def get_by_dedup_key(
        self,
        *,
        source_system: str,
        event_type: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        for ev in self.events.values():
            if (
                ev.source_system == source_system
                and ev.event_type == event_type
                and ev.external_dedup_key == external_dedup_key
            ):
                return ev
        return None

    async def get_by_source_and_dedup_key(
        self,
        *,
        source_system: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        for ev in self.events.values():
            if ev.source_system == source_system and ev.external_dedup_key == external_dedup_key:
                return ev
        return None

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        self.events[event.id] = event
        return Result.ok(event)


class _FakeCorrelationResolver:
    def __init__(self, targets: dict[str, StreamSignalTarget]) -> None:
        self._targets = targets
        self.late_signals: list[tuple[str, JsonDict]] = []

    async def resolve_signal_target(
        self,
        *,
        correlation_key: str,
        payload: JsonDict,
    ) -> Result[StreamSignalTarget | None, DomainError]:
        _ = payload
        return Result.ok(self._targets.get(correlation_key))

    async def record_late_signal(
        self,
        *,
        record_id: str,
        payload: JsonDict,
    ) -> Result[None, DomainError]:
        self.late_signals.append((record_id, payload))
        return Result.ok(None)


def _make_msg(
    payload_bytes: bytes,
    *,
    offset: int = 1,
    key: str | None = None,
    ack_token: str | None = None,
    partition: int | None = 0,
) -> ReceivedMessage:
    resolved_token = ack_token if ack_token is not None else f"{partition or 0}:{offset}"
    return ReceivedMessage(
        topic="energy.commands.inbound",
        ack_token=resolved_token,
        message_id=f"msg-{resolved_token}",
        payload_bytes=payload_bytes,
        key=key,
        headers={},
        timestamp_utc=datetime(2026, 6, 15, 10, 0, tzinfo=UTC),
        partition=partition,
        offset=offset if partition is not None else None,
    )


def _start_async_spec() -> StreamTriggerSpec:
    return StreamTriggerSpec(
        trigger_name="remote_disconnect_commands",
        topic="energy.commands.inbound",
        consumer_group="g-cmd",
        workflow_type_name="energy.RemoteDisconnectBatchWorkflow",
        task_queue=WorkflowTaskQueue.DEFAULT,
        dispatch_mode=StreamDispatchMode.START_ASYNC,
    )


def _signal_spec() -> StreamTriggerSpec:
    return StreamTriggerSpec(
        trigger_name="hes_command_responses",
        topic="energy.hes.command_responses",
        consumer_group="g-hes",
        workflow_type_name="energy.RemoteDisconnectBatchWorkflow",
        task_queue=WorkflowTaskQueue.DEFAULT,
        dispatch_mode=StreamDispatchMode.SIGNAL_WORKFLOW,
        signal_name="hes_command_result",
        correlation_key_path="command_id",
    )


async def _async_true() -> bool:
    return True


async def _async_none() -> None:
    return None
