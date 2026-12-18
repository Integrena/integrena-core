"""Unit tests for TemporalStreamBridge START_ASYNC & SIGNAL_WORKFLOW modes and worker adapters."""

from __future__ import annotations

import ipaddress
import json
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import cast

import pytest
from temporalio.client import Client
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from audit import RawEventAudit
from config import RuntimeSettings
from connections import ConnectionAuthType, ConnectionProtocol, ConnectionSpec, ConnectionStatus
from energy_canonical import (
    CommandResponseMode,
    CommandTransport,
    ConnectionCategory,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandType,
)
from energy_store import DatabaseProviderDeviceCommandRepository
from energy_worker_plugin import DeviceCommandStreamCorrelationResolver
from http_client import DistributedOAuth2Config, OAuth2TokenRecord
from pubsub import (
    BatchConsumerPort,
    BatchMessageHandler,
    BrokerConnectionProfile,
    ConnectionBrokerPool,
    ConsumerVerdict,
    KafkaSaslMechanism,
    KafkaSecurityProtocol,
    MessagePublisherPort,
    OAuthTokenProviderPort,
    PublishReceipt,
    PubSubEnvelope,
    ReceivedMessage,
    SchemaValidatorPort,
)
from security import IpAddress, SsrfPolicy
from seedwork import DomainError, InternalError, JsonDict, Result, TransientError
from storage.adapters import ObstoreObjectStorage
from temporal import (
    StreamDispatchMode,
    StreamSignalTarget,
    WorkflowStreamTriggerSpec,
    WorkflowTaskQueue,
)
from worker.dependencies import (
    ConnectionBackedCommandMessagePublisher,
    _DistributedOAuth2KafkaTokenProvider,
    build_kafka_security_config,
)
from worker.stream_bridge import (
    TemporalStreamBridge,
    _deterministic_batch_id,
    build_temporal_async_start_dispatcher,
    build_temporal_signal_dispatcher,
    plan_stream_batch_chunks,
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
                    broker_ref="0:1",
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
    adapter = ConnectionBackedCommandMessagePublisher(
        default_publisher=stub,
        broker_pool=ConnectionBrokerPool(),
    )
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
                    message_id="msg-001",
                    broker_ref="0:1",
                    partition=0,
                    offset=1,
                )
            )

    stub = _StubPub()
    pub = ConnectionBackedCommandMessagePublisher(
        default_publisher=cast("MessagePublisherPort", stub),
        broker_pool=ConnectionBrokerPool(),
    )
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
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_INSTANCE_ID": "test-util",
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

    pub = ConnectionBackedCommandMessagePublisher(
        default_publisher=cast("MessagePublisherPort", _FailingStartPub()),
        broker_pool=ConnectionBrokerPool(),
    )
    res = await pub.publish_json(topic="mdm.callbacks", key="k1", payload_bytes=b'{"ok":true}')
    assert res.is_err
    assert res.unwrap_err().code == "BROKER_PUBLISHER_START_FAILED"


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


@pytest.mark.unit
def test_plan_stream_batch_chunks_bisects_when_wire_size_exceeds_limit() -> None:
    spec = WorkflowStreamTriggerSpec(
        trigger_name="outages",
        topic="energy.outages.realtime",
        consumer_group="g-out",
        workflow_cls=_DummyWf,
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
async def test_connection_backed_publisher_routes_external_kafka_connection_via_pool() -> None:
    class _Resolver:
        async def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]:
            assert hostname == "hes-ext.utility.example"
            return (ipaddress.ip_address("93.184.216.34"),)

    class _ExtPub(MessagePublisherPort):
        def __init__(self) -> None:
            self.sent: list[tuple[str, PubSubEnvelope]] = []
            self.fatal_once = False
            self.closed = 0

        async def start(self) -> None:
            return None

        async def publish(
            self, destination_uri: str, envelope: PubSubEnvelope
        ) -> Result[PublishReceipt, DomainError]:
            if self.fatal_once:
                return Result.fail(
                    InternalError(code="KAFKA_PRODUCER_FATAL", message="fatal broker error")
                )
            self.sent.append((destination_uri, envelope))
            return Result.ok(
                PublishReceipt(
                    destination_uri=destination_uri,
                    topic="itron.hes.commands",
                    message_id="ext-msg-1",
                    broker_ref="0:1",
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
            self.closed += 1

    class _Builder:
        def __init__(self) -> None:
            self.pubs: list[_ExtPub] = []

        @property
        def scheme(self) -> str:
            return "kafka"

        def build_publisher(
            self,
            profile: BrokerConnectionProfile,
            *,
            schema_validator: SchemaValidatorPort | None = None,
            oauth_token_provider: OAuthTokenProviderPort | None = None,
        ) -> Result[MessagePublisherPort, DomainError]:
            _ = (profile, schema_validator, oauth_token_provider)
            pub = _ExtPub()
            self.pubs.append(pub)
            return Result.ok(pub)

        def build_consumer(
            self,
            profile: BrokerConnectionProfile,
            *,
            source_uri: str,
            group_id: str,
            handler: BatchMessageHandler,
            dlq_publisher: MessagePublisherPort | None = None,
            dlq_destination_uri: str | None = None,
            max_batch_size: int = 1000,
            max_batch_wait_ms: int = 200,
            oauth_token_provider: OAuthTokenProviderPort | None = None,
        ) -> Result[BatchConsumerPort, DomainError]:
            _ = (
                profile,
                source_uri,
                group_id,
                handler,
                dlq_publisher,
                dlq_destination_uri,
                max_batch_size,
                max_batch_wait_ms,
                oauth_token_provider,
            )
            raise AssertionError("not used")

    class _SecretStore:
        def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
            assert secret_ref == "itron_kafka_sasl"
            return Result.ok('{"username":"svc","password":"pw","mechanism":"SCRAM-SHA-512"}')

    builder = _Builder()
    pool = ConnectionBrokerPool(
        builders=(builder,),
        ssrf_policy=SsrfPolicy(),
        host_resolver=_Resolver(),
    )
    default_pub = _ExtPub()
    publisher = ConnectionBackedCommandMessagePublisher(
        default_publisher=default_pub,
        broker_pool=pool,
        secret_provider=_SecretStore(),
        allow_plaintext_brokers=False,
    )
    ext_conn = ConnectionSpec.create(
        slug="itron-hes-ext",
        name="Itron HES Kafka",
        category=ConnectionCategory.HES.value,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="hes-ext.utility.example:9093",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="itron_kafka_sasl",
    ).unwrap()

    ok = await publisher.publish_json(
        topic="itron.hes.commands",
        key="MTR-1",
        payload_bytes=b'{"cmd":1}',
        connection=ext_conn,
    )
    assert ok.is_ok
    assert ok.unwrap() == "ext-msg-1"
    assert len(default_pub.sent) == 0
    assert len(builder.pubs) == 1
    assert len(builder.pubs[0].sent) == 1

    # Simulate KAFKA_PRODUCER_FATAL -> auto-invalidate & translate to retryable BROKER_PUBLISH_FAILED
    builder.pubs[0].fatal_once = True
    fatal_res = await publisher.publish_json(
        topic="itron.hes.commands",
        key="MTR-2",
        payload_bytes=b'{"cmd":2}',
        connection=ext_conn,
    )
    assert fatal_res.is_err
    assert isinstance(fatal_res.unwrap_err(), TransientError)
    assert fatal_res.unwrap_err().code == "BROKER_PUBLISH_FAILED"
    assert builder.pubs[0].closed == 1

    # Next publish recreates a fresh external producer cleanly
    recovered = await publisher.publish_json(
        topic="itron.hes.commands",
        key="MTR-2",
        payload_bytes=b'{"cmd":2}',
        connection=ext_conn,
    )
    assert recovered.is_ok
    assert len(builder.pubs) == 2
    await publisher.aclose()
    assert builder.pubs[1].closed == 1


@pytest.mark.unit
async def test_distributed_oauth2_kafka_token_provider_bridges_token_manager() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)

    class _FakeTokenMgr:
        def __init__(self, *, fail: bool = False) -> None:
            self._fail = fail

        async def get_valid_token(
            self, config: DistributedOAuth2Config
        ) -> Result[OAuth2TokenRecord, DomainError]:
            if self._fail:
                return Result.fail(TransientError(code="IDP_DOWN", message="idp unreachable"))
            return Result.ok(
                OAuth2TokenRecord(
                    connection_id=config.connection_id,
                    access_token="oauth-access-123",
                    expires_at_utc=now + timedelta(minutes=10),
                    updated_at_utc=now,
                )
            )

        async def refresh_if_unchanged(
            self, config: DistributedOAuth2Config, *, stale_access_token: str | None = None
        ) -> Result[OAuth2TokenRecord, DomainError]:
            _ = stale_access_token
            return await self.get_valid_token(config)

    cfg = DistributedOAuth2Config(
        connection_id="ig_conn_oauth",
        token_url="https://idp.example.com/oauth/token",
        client_id="cli-1",
        client_secret="sec-1",
    )
    ok_provider = _DistributedOAuth2KafkaTokenProvider(_FakeTokenMgr(), cfg)
    bearer = await ok_provider.token()
    assert bearer.access_token == "oauth-access-123"
    assert bearer.expires_at_epoch == (now + timedelta(minutes=10)).timestamp()

    fail_provider = _DistributedOAuth2KafkaTokenProvider(_FakeTokenMgr(fail=True), cfg)
    with pytest.raises(RuntimeError, match="IDP_DOWN"):
        await fail_provider.token()


@pytest.mark.unit
async def test_connection_backed_publisher_rejects_inactive_or_non_kafka_connection() -> None:
    class _UnusedPub(MessagePublisherPort):
        async def start(self) -> None:
            return None

        async def publish(
            self, destination_uri: str, envelope: PubSubEnvelope
        ) -> Result[PublishReceipt, DomainError]:
            _ = (destination_uri, envelope)
            raise AssertionError("should not publish")

        async def publish_batch(
            self, destination_uri: str, envelopes: Sequence[PubSubEnvelope]
        ) -> Result[tuple[PublishReceipt, ...], DomainError]:
            _ = (destination_uri, envelopes)
            return Result.ok(())

        async def flush(self) -> None:
            return None

        async def close(self) -> None:
            return None

    publisher = ConnectionBackedCommandMessagePublisher(
        default_publisher=_UnusedPub(),
        broker_pool=ConnectionBrokerPool(),
    )
    inactive_conn = ConnectionSpec(
        id="ig_conn_disabled",
        slug="disabled-hes",
        name="Disabled HES",
        category=ConnectionCategory.HES.value,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="hes-ext.utility.example:9093",
        auth_type=ConnectionAuthType.SASL_SSL,
        status=ConnectionStatus.DISABLED,
        secret_ref="itron_kafka_sasl",
    )
    res_inactive = await publisher.publish_json(
        topic="itron.hes.commands",
        key="MTR-1",
        payload_bytes=b"{}",
        connection=inactive_conn,
    )
    assert res_inactive.is_err
    assert res_inactive.unwrap_err().code == "BROKER_CONNECTION_INACTIVE"

    rest_conn = ConnectionSpec.create(
        slug="rest-hes",
        name="REST HES",
        category=ConnectionCategory.HES.value,
        vendor="itron",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://hes.utility.example",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    res_wrong_proto = await publisher.publish_json(
        topic="itron.hes.commands",
        key="MTR-1",
        payload_bytes=b"{}",
        connection=rest_conn,
    )
    assert res_wrong_proto.is_err
    assert res_wrong_proto.unwrap_err().code == "UNSUPPORTED_BROKER_SCHEME"


@pytest.mark.unit
async def test_connection_backed_publisher_requires_token_manager_for_oauthbearer() -> None:
    class _UnusedPub(MessagePublisherPort):
        async def start(self) -> None:
            return None

        async def publish(
            self, destination_uri: str, envelope: PubSubEnvelope
        ) -> Result[PublishReceipt, DomainError]:
            _ = (destination_uri, envelope)
            raise AssertionError("should not publish")

        async def publish_batch(
            self, destination_uri: str, envelopes: Sequence[PubSubEnvelope]
        ) -> Result[tuple[PublishReceipt, ...], DomainError]:
            _ = (destination_uri, envelopes)
            return Result.ok(())

        async def flush(self) -> None:
            return None

        async def close(self) -> None:
            return None

    class _OAuthSecretStore:
        def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
            _ = secret_ref
            return Result.ok(
                json.dumps(
                    {
                        "mechanism": "OAUTHBEARER",
                        "token_url": "https://idp.example.com/oauth/token",
                        "client_id": "cli-1",
                        "client_secret": "sec-1",
                    }
                )
            )

    publisher = ConnectionBackedCommandMessagePublisher(
        default_publisher=_UnusedPub(),
        broker_pool=ConnectionBrokerPool(),
        secret_provider=_OAuthSecretStore(),
        oauth2_token_manager=None,
    )
    oauth_conn = ConnectionSpec.create(
        slug="oauth-hes",
        name="OAuth HES",
        category=ConnectionCategory.HES.value,
        vendor="itron",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="hes-ext.utility.example:9093",
        auth_type=ConnectionAuthType.SASL_SSL,
        secret_ref="oauth_secret",
    ).unwrap()
    res = await publisher.publish_json(
        topic="itron.hes.commands",
        key="MTR-1",
        payload_bytes=b"{}",
        connection=oauth_conn,
    )
    assert res.is_err
    assert res.unwrap_err().code == "OAUTH2_TOKEN_MANAGER_UNAVAILABLE"


@pytest.mark.unit
def test_plan_stream_batch_chunks_recursively_bisects_tight_protobuf_ceiling() -> None:
    spec = WorkflowStreamTriggerSpec(
        trigger_name="outages",
        topic="energy.outages.realtime",
        consumer_group="g-out",
        workflow_cls=_DummyWf,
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


@pytest.mark.unit
async def test_connection_backed_publisher_recovers_default_bus_after_fatal_error() -> None:
    class _RecoverableDefaultPub(MessagePublisherPort):
        def __init__(self, *, tag: str, fail_fatal: bool) -> None:
            self.tag = tag
            self.fail_fatal = fail_fatal
            self.closed = 0

        async def start(self) -> None:
            return None

        async def publish(
            self, destination_uri: str, envelope: PubSubEnvelope
        ) -> Result[PublishReceipt, DomainError]:
            _ = envelope
            if self.fail_fatal:
                return Result.fail(
                    InternalError(code="KAFKA_PRODUCER_FATAL", message="broker epoch fenced")
                )
            return Result.ok(
                PublishReceipt(
                    destination_uri=destination_uri,
                    topic="energy.hes.commands",
                    message_id=f"{self.tag}-ok",
                    broker_ref="0:1",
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
            self.closed += 1

    created: list[_RecoverableDefaultPub] = []

    def _factory() -> MessagePublisherPort:
        pub = _RecoverableDefaultPub(tag=f"default-{len(created) + 1}", fail_fatal=False)
        created.append(pub)
        return pub

    first_default = _RecoverableDefaultPub(tag="default-0", fail_fatal=True)
    publisher = ConnectionBackedCommandMessagePublisher(
        default_publisher=first_default,
        default_publisher_factory=_factory,
        broker_pool=ConnectionBrokerPool(),
    )
    err_res = await publisher.publish_json(
        topic="energy.hes.commands",
        key="M-1",
        payload_bytes=b"{}",
    )
    assert err_res.is_err
    assert isinstance(err_res.unwrap_err(), TransientError)
    assert err_res.unwrap_err().code == "BROKER_PUBLISH_FAILED"
    assert first_default.closed == 1

    ok_res = await publisher.publish_json(
        topic="energy.hes.commands",
        key="M-1",
        payload_bytes=b"{}",
    )
    assert ok_res.is_ok
    assert ok_res.unwrap() == "default-1-ok"
    assert len(created) == 1
    await publisher.aclose()
    assert created[0].closed == 1


@pytest.mark.unit
async def test_distributed_oauth2_kafka_token_provider_rotates_revoked_token() -> None:
    now = datetime.now(UTC)

    class _RotatingTokenMgr:
        def __init__(self) -> None:
            self.refresh_calls: list[str | None] = []

        async def get_valid_token(
            self, config: DistributedOAuth2Config
        ) -> Result[OAuth2TokenRecord, DomainError]:
            return Result.ok(
                OAuth2TokenRecord(
                    connection_id=config.connection_id,
                    access_token="tok-initial",
                    expires_at_utc=now + timedelta(minutes=30),
                    updated_at_utc=now,
                )
            )

        async def refresh_if_unchanged(
            self, config: DistributedOAuth2Config, *, stale_access_token: str | None = None
        ) -> Result[OAuth2TokenRecord, DomainError]:
            self.refresh_calls.append(stale_access_token)
            return Result.ok(
                OAuth2TokenRecord(
                    connection_id=config.connection_id,
                    access_token="tok-rotated",
                    expires_at_utc=now + timedelta(minutes=15),
                    updated_at_utc=now,
                )
            )

    cfg = DistributedOAuth2Config(
        connection_id="ig_conn_oauth_rot",
        token_url="https://idp.example.com/oauth/token",
        client_id="cli-1",
        client_secret="sec-1",
    )
    mgr = _RotatingTokenMgr()
    provider = _DistributedOAuth2KafkaTokenProvider(mgr, cfg)
    first = await provider.token()
    assert first.access_token == "tok-initial"
    assert mgr.refresh_calls == []

    # Second call sees same active token -> forces refresh_if_unchanged
    second = await provider.token()
    assert second.access_token == "tok-rotated"
    assert mgr.refresh_calls == ["tok-initial"]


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


@pytest.mark.unit
async def test_connection_backed_publisher_fails_closed_after_aclose() -> None:
    factory_calls = 0

    class _SimplePub(MessagePublisherPort):
        def __init__(self) -> None:
            self.started = 0
            self.closed = 0

        async def start(self) -> None:
            self.started += 1

        async def publish(
            self, destination_uri: str, envelope: PubSubEnvelope
        ) -> Result[PublishReceipt, DomainError]:
            _ = (destination_uri, envelope)
            return Result.ok(
                PublishReceipt(
                    destination_uri="kafka://t",
                    topic="t",
                    message_id="m1",
                    broker_ref="0:1",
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
            self.closed += 1

    def _factory() -> MessagePublisherPort:
        nonlocal factory_calls
        factory_calls += 1
        return _SimplePub()

    initial_pub = _SimplePub()
    publisher = ConnectionBackedCommandMessagePublisher(
        default_publisher=initial_pub,
        default_publisher_factory=_factory,
        broker_pool=ConnectionBrokerPool(),
    )
    await publisher.aclose()
    res = await publisher.publish_json(topic="t", key="k", payload_bytes=b"{}")
    assert res.is_err
    assert isinstance(res.unwrap_err(), TransientError)
    assert res.unwrap_err().code == "BROKER_POOL_CLOSED"
    assert initial_pub.started == 0

    await publisher._reset_default_publisher(initial_pub)
    assert factory_calls == 0
