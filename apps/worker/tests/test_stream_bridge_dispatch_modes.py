"""Unit tests for TemporalStreamBridge START_ASYNC & SIGNAL_WORKFLOW modes and worker adapters."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import cast

import pytest
from temporalio.client import Client
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from audit import RawEventAudit
from config import CellSettings
from energy_canonical import (
    CommandResponseMode,
    CommandTransport,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandType,
)
from energy_store import DatabaseProviderDeviceCommandRepository
from pubsub import (
    ConsumerVerdict,
    KafkaSaslMechanism,
    KafkaSecurityProtocol,
    MessagePublisherPort,
    PublishReceipt,
    PubSubEnvelope,
    ReceivedMessage,
)
from seedwork import DomainError, JsonDict, Result, TransientError
from storage.adapters import ObstoreObjectStorage
from temporal import StreamDispatchMode, WorkflowStreamTriggerSpec, WorkflowTaskQueue
from worker.dependencies import (
    DeviceCommandStreamCorrelationResolver,
    PubSubCommandMessagePublisher,
    build_kafka_security_config,
)
from worker.stream_bridge import (
    StreamSignalTarget,
    TemporalStreamBridge,
    build_temporal_async_start_dispatcher,
    build_temporal_signal_dispatcher,
)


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


def _make_msg(payload_bytes: bytes, *, offset: int = 1, key: str | None = None) -> ReceivedMessage:
    return ReceivedMessage(
        topic="energy.commands.inbound",
        partition=0,
        offset=offset,
        message_id=f"msg-{offset}",
        payload_bytes=payload_bytes,
        key=key,
        headers={},
        timestamp_utc=datetime(2026, 6, 15, 10, 0, tzinfo=UTC),
    )


def _start_async_spec() -> WorkflowStreamTriggerSpec:
    return WorkflowStreamTriggerSpec(
        trigger_name="remote_disconnect_commands",
        topic="energy.commands.inbound",
        consumer_group="g-cmd",
        workflow_cls=_DummyWf,
        workflow_type_name="energy.RemoteDisconnectBatchWorkflow",
        task_queue=WorkflowTaskQueue.DEFAULT,
        dispatch_mode=StreamDispatchMode.START_ASYNC,
    )


def _signal_spec() -> WorkflowStreamTriggerSpec:
    return WorkflowStreamTriggerSpec(
        trigger_name="hes_command_responses",
        topic="energy.hes.command_responses",
        consumer_group="g-hes",
        workflow_cls=_DummyWf,
        workflow_type_name="energy.RemoteDisconnectBatchWorkflow",
        task_queue=WorkflowTaskQueue.DEFAULT,
        dispatch_mode=StreamDispatchMode.SIGNAL_WORKFLOW,
        signal_name="hes_command_result",
        correlation_key_path="command_id",
    )


@pytest.mark.unit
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


@pytest.mark.unit
async def test_pubsub_command_message_publisher_publishes_with_filtered_headers() -> None:
    class _StubPub:
        def __init__(self) -> None:
            self.started = False
            self.closed = False
            self.published: list[tuple[str, PubSubEnvelope]] = []

        async def start(self) -> None:
            self.started = True

        async def publish(
            self, destination_uri: str, envelope: PubSubEnvelope
        ) -> Result[PublishReceipt, DomainError]:
            self.published.append((destination_uri, envelope))
            return Result.ok(
                PublishReceipt(
                    destination_uri=destination_uri,
                    topic="energy.hes.commands",
                    message_id="kafka-msg-1",
                    partition=0,
                    offset=1,
                )
            )

        async def publish_batch(
            self, destination_uri: str, envelopes: Sequence[PubSubEnvelope]
        ) -> Result[tuple[PublishReceipt, ...], DomainError]:
            _ = (destination_uri, envelopes)
            return Result.ok(())

        async def flush(self) -> None:
            return None

        async def close(self) -> None:
            self.closed = True

    stub = _StubPub()
    adapter = PubSubCommandMessagePublisher(stub)
    assert stub.started is False
    res = await adapter.publish_json(
        topic="energy.hes.commands",
        key="M-1",
        payload_bytes=b'{"ok":true}',
        correlation_id="cor-1",
        headers={"x-correlation-id": "ignored", "x-custom": "kept"},
    )
    assert res.is_ok
    assert res.unwrap() == "kafka-msg-1"
    assert stub.started is True
    assert stub.published[0][0] == "kafka://energy.hes.commands"
    assert stub.published[0][1].headers == (("x-custom", "kept"),)
    await adapter.aclose()
    assert stub.closed is True


@pytest.mark.unit
def test_stream_bridge_validates_required_dependencies_per_dispatch_mode() -> None:
    exec_spec = WorkflowStreamTriggerSpec(
        trigger_name="sync_trig",
        topic="t1",
        consumer_group="g1",
        workflow_cls=_DummyWf,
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


@pytest.mark.unit
async def test_device_command_correlation_resolver_resolves_signal_targets() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-COR-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.KAFKA,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.KAFKA,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="wf-corr-1",
        now_utc=now,
    ).unwrap()
    cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-1",
            meter_serial="M-1",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id=None,
            hes_transport=CommandTransport.KAFKA,
            hes_device_id="DEV-1",
            hes_command_id="hes-cmd-99",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now,
        )
        .unwrap()
    )

    class _StubCommandRepo:
        def __init__(self) -> None:
            self.cmd = cmd
            self.saved: list[DeviceCommand] = []

        async def get_command_by_id(self, command_id: str) -> DeviceCommand | None:
            return self.cmd if command_id == self.cmd.id else None

        async def get_command_by_hes_command_id(
            self, *, hes_vendor: str, hes_command_id: str
        ) -> DeviceCommand | None:
            if hes_vendor == "landis_gyr" and hes_command_id == "hes-cmd-99":
                return self.cmd
            return None

        async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None:
            return batch if batch_id == batch.id else None

        async def save_commands(
            self, commands: Sequence[DeviceCommand]
        ) -> Result[tuple[DeviceCommand, ...], DomainError]:
            self.saved.extend(commands)
            return Result.ok(tuple(commands))

    repo = _StubCommandRepo()
    resolver = DeviceCommandStreamCorrelationResolver(
        cast("DatabaseProviderDeviceCommandRepository", repo)
    )
    by_id = (await resolver.resolve_signal_target(correlation_key=cmd.id, payload={})).unwrap()
    assert by_id == StreamSignalTarget(workflow_id="wf-corr-1", record_id=cmd.id, is_terminal=False)

    by_hes = (
        await resolver.resolve_signal_target(
            correlation_key="hes-cmd-99",
            payload={"hes_vendor": "landis_gyr", "hes_command_id": "hes-cmd-99"},
        )
    ).unwrap()
    assert by_hes == StreamSignalTarget(
        workflow_id="wf-corr-1", record_id=cmd.id, is_terminal=False
    )

    missing = (await resolver.resolve_signal_target(correlation_key="nope", payload={})).unwrap()
    assert missing is None

    late_res = await resolver.record_late_signal(record_id=cmd.id, payload={"status": "SUCCEEDED"})
    assert late_res.is_ok
    assert len(repo.saved) == 1
    assert repo.saved[0].late_callback_json == {"status": "SUCCEEDED"}

    missing_late = await resolver.record_late_signal(record_id="ig_cmd_missing", payload={})
    assert missing_late.is_ok


@pytest.mark.unit
async def test_device_command_correlation_resolver_maps_db_outages_to_transient_error() -> None:
    class _FailingRepo:
        async def get_command_by_id(self, command_id: str) -> DeviceCommand | None:
            _ = command_id
            raise ConnectionError("pg down")

        async def get_command_by_hes_command_id(
            self, *, hes_vendor: str, hes_command_id: str
        ) -> DeviceCommand | None:
            _ = (hes_vendor, hes_command_id)
            raise ConnectionError("pg down")

        async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None:
            _ = batch_id
            raise ConnectionError("pg down")

        async def save_commands(
            self, commands: Sequence[DeviceCommand]
        ) -> Result[tuple[DeviceCommand, ...], DomainError]:
            _ = commands
            raise ConnectionError("pg down")

    resolver = DeviceCommandStreamCorrelationResolver(
        cast("DatabaseProviderDeviceCommandRepository", _FailingRepo())
    )
    resolve_res = await resolver.resolve_signal_target(correlation_key="ig_cmd_1", payload={})
    assert resolve_res.is_err
    assert resolve_res.unwrap_err().code == "STREAM_CORRELATION_DB_UNAVAILABLE"

    late_res = await resolver.record_late_signal(record_id="ig_cmd_1", payload={"status": "FAILED"})
    assert late_res.is_err
    assert late_res.unwrap_err().code == "STREAM_LATE_SIGNAL_DB_UNAVAILABLE"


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

    spec = WorkflowStreamTriggerSpec(
        trigger_name="hes_command_responses",
        topic="energy.hes.command_responses",
        consumer_group="g-hes",
        workflow_cls=_DummyWf,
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


async def _async_true() -> bool:
    return True


@pytest.mark.unit
async def test_pubsub_command_message_publisher_preserves_event_type() -> None:
    class _StubPub:
        def __init__(self) -> None:
            self.started = 0
            self.closed = 0
            self.published: list[tuple[str, PubSubEnvelope]] = []
            self.fail = False

        async def start(self) -> None:
            self.started += 1

        async def close(self) -> None:
            self.closed += 1

        async def publish(
            self, destination_uri: str, envelope: PubSubEnvelope
        ) -> Result[PublishReceipt, DomainError]:
            if self.fail:
                return Result.fail(
                    TransientError(code="BROKER_DOWN", message="down", remediation_hint="retry")
                )
            self.published.append((destination_uri, envelope))
            return Result.ok(
                PublishReceipt(
                    destination_uri=destination_uri,
                    topic="mdm.callbacks",
                    partition=0,
                    offset=1,
                    message_id="msg-001",
                )
            )

    stub = _StubPub()
    pub = PubSubCommandMessagePublisher(cast("MessagePublisherPort", stub))
    res = await pub.publish_json(
        topic="mdm.callbacks",
        key="batch-1",
        payload_bytes=b'{"ok":true}',
        correlation_id="cor-1",
        headers={"X-Custom": "val", "x-event-type": "ignored-reserved"},
        event_type="energy.mdm_command_callback",
    )
    assert res.is_ok and res.unwrap() == "msg-001"
    assert stub.started == 1
    uri, env = stub.published[0]
    assert uri == "kafka://mdm.callbacks"
    assert env.event_type == "energy.mdm_command_callback"
    assert dict(env.headers) == {"X-Custom": "val"}

    stub.fail = True
    err_res = await pub.publish_json(
        topic="kafka://mdm.callbacks",
        key="batch-2",
        payload_bytes=b'{"ok":false}',
    )
    assert err_res.is_err
    await pub.aclose()
    assert stub.closed == 1


@pytest.mark.unit
def test_build_kafka_security_config_parses_sasl_ssl() -> None:
    settings = CellSettings.from_env(
        {
            "INTEGRENA_UTILITY_ID": "test-util",
            "INTEGRENA_ENV": "local",
            "INTEGRENA_DATABASE_URL": "postgresql+asyncpg://u:p@localhost:5432/db",
        }
    )
    cfg = build_kafka_security_config(
        settings,
        environ={
            "INTEGRENA_KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
            "INTEGRENA_KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
            "INTEGRENA_KAFKA_SASL_USERNAME": "svc_worker",
            "INTEGRENA_KAFKA_SASL_PASSWORD": "secret",
            "INTEGRENA_KAFKA_CA_FILE": "/etc/certs/ca.crt",
        },
    )
    assert cfg.protocol is KafkaSecurityProtocol.SASL_SSL
    assert cfg.sasl_mechanism is KafkaSaslMechanism.SCRAM_SHA_512
    assert cfg.sasl_username == "svc_worker"
    assert cfg.ca_file == "/etc/certs/ca.crt"


@pytest.mark.unit
async def test_pubsub_command_message_publisher_returns_transient_error_on_start_failure() -> None:
    class _FailingStartPub:
        async def start(self) -> None:
            raise OSError("broker unreachable")

        async def close(self) -> None:
            return None

        async def publish(
            self, destination_uri: str, envelope: PubSubEnvelope
        ) -> Result[PublishReceipt, DomainError]:
            _ = (destination_uri, envelope)
            raise AssertionError("publish should not run when start fails")

    pub = PubSubCommandMessagePublisher(cast("MessagePublisherPort", _FailingStartPub()))
    res = await pub.publish_json(topic="mdm.callbacks", key="k1", payload_bytes=b'{"ok":true}')
    assert res.is_err
    assert res.unwrap_err().code == "KAFKA_PUBLISHER_START_FAILED"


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


async def _async_none() -> None:
    return None


@pytest.mark.unit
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
