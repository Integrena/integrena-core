"""SRP unit tests for multi-transport HES disconnect, live CIS billing, and MDM callback adapters."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionStatus,
)
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryReceipt,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from energy_canonical import (
    CommandResponseMode,
    CommandTransport,
    ConnectionCategory,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    HesDispatchMode,
)
from energy_connectors.enterprise import (
    ConnectionRoutedHesCommandAdapter,
    KafkaHesDeviceCommandAdapter,
    MdmCommandCallbackAdapter,
    RestCisBillingAdapter,
    RestHesDeviceCommandAdapter,
)
from energy_connectors.ports import CommandMessagePublisherPort
from http_client import HttpClientPort, HttpResponseSnapshot
from seedwork import DomainError, JsonDict, NotFoundError, Result, TransientError


class _FakeConnRepo:
    def __init__(self, connections: tuple[ConnectionSpec, ...]) -> None:
        self._connections = {c.id: c for c in connections}

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return tuple(self._connections.values())

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self._connections.get(connection_id)

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        for c in self._connections.values():
            if c.slug == slug:
                return c
        return None

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        self._connections[spec.id] = spec
        return Result.ok(spec)

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        return Result.ok(self._connections.pop(connection_id, None) is not None)

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        _ = connection_id
        return ()

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        return ()

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        _ = entity_id
        return None

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        return Result.ok(entity)

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        _ = (entity_id, checkpoint_cursor, records_synced_delta, synced_at_utc)
        return Result.fail(NotFoundError(code="NOT_FOUND", message="Unused in unit test"))

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        _ = entity_id
        return Result.ok(False)


class _StubDeliveryExecutor:
    def __init__(self) -> None:
        self.requests: list[DeliveryExecutionRequest] = []
        self._seen: dict[str, DeliveryReceipt] = {}

    async def execute(
        self,
        request: DeliveryExecutionRequest,
        transport_fn: Callable[
            [], Awaitable[Result[DeliveryTransportOutcome, DeliveryTransportFailure]]
        ],
    ) -> Result[DeliveryReceipt, DomainError]:
        self.requests.append(request)
        if request.idempotency_key in self._seen:
            prior = self._seen[request.idempotency_key]
            return Result.ok(
                DeliveryReceipt(
                    delivery_ledger_id=prior.delivery_ledger_id,
                    idempotency_key=prior.idempotency_key,
                    target_system=prior.target_system,
                    transport=prior.transport,
                    http_status_code=prior.http_status_code,
                    external_ack_id=prior.external_ack_id,
                    was_idempotent_replay=True,
                    response_payload_json=prior.response_payload_json,
                )
            )
        outcome_res = await transport_fn()
        if outcome_res.is_err:
            return Result.fail(outcome_res.unwrap_err().error)
        outcome = outcome_res.unwrap()
        receipt = DeliveryReceipt(
            delivery_ledger_id=f"ig_dlv_{len(self._seen) + 1:06d}",
            idempotency_key=request.idempotency_key,
            target_system=request.target_system,
            transport=request.transport,
            http_status_code=outcome.http_status_code,
            external_ack_id=outcome.external_ack_id,
            was_idempotent_replay=False,
            response_payload_json=outcome.response_payload_json,
        )
        self._seen[request.idempotency_key] = receipt
        return Result.ok(receipt)


class _FakeHttpClient(HttpClientPort):
    def __init__(
        self,
        responses: list[Result[HttpResponseSnapshot, DomainError]],
    ) -> None:
        self._responses = list(responses)
        self.calls: list[tuple[str, str, dict[str, str], bytes]] = []

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        json_body: JsonDict | None = None,
        content: bytes | None = None,
        content_factory: Callable[[], bytes] | None = None,
        params: Mapping[str, str] | None = None,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        _ = (json_body, content_factory, params)
        self.calls.append((method, url, dict(headers or {}), content or b""))
        return self._responses.pop(0)


class _FakeKafkaPublisher(CommandMessagePublisherPort):
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.published: list[tuple[str, str, bytes, str | None]] = []
        self.connections: list[ConnectionSpec | None] = []

    async def publish_json(
        self,
        *,
        topic: str,
        key: str,
        payload_bytes: bytes,
        correlation_id: str | None = None,
        headers: Mapping[str, str] | None = None,
        event_type: str = "energy.device_command",
        connection: ConnectionSpec | None = None,
    ) -> Result[str, DomainError]:
        _ = (headers, event_type)
        if self.fail:
            return Result.fail(TransientError(code="BROKER_DOWN", message="Kafka unreachable"))
        self.published.append((topic, key, payload_bytes, correlation_id))
        self.connections.append(connection)
        return Result.ok(f"msg-{len(self.published)}")


def _make_conn(
    *,
    conn_id: str,
    slug: str,
    category: ConnectionCategory,
    protocol: ConnectionProtocol,
    vendor: str,
    endpoint_url: str,
    public_config_json: JsonDict | None = None,
    status: ConnectionStatus = ConnectionStatus.ACTIVE,
) -> ConnectionSpec:
    return ConnectionSpec(
        id=conn_id,
        slug=slug,
        name=slug,
        category=category.value,
        protocol=protocol,
        vendor=vendor,
        endpoint_url=endpoint_url,
        auth_type=ConnectionAuthType.NONE,
        status=status,
        public_config_json=dict(public_config_json or {}),
    )


def _make_batch(
    *,
    response_mode: CommandResponseMode = CommandResponseMode.AGGREGATED_FINAL,
    callback_transport: CommandTransport = CommandTransport.WEBHOOK,
    callback_target: str | None = "https://mdm.example.com/callbacks",
) -> DeviceCommandBatch:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    return DeviceCommandBatch.create(
        external_batch_id="MDM-BATCH-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=response_mode,
        callback_transport=callback_transport,
        callback_target=callback_target,
        expires_at_utc=now + timedelta(hours=4),
        total_count=1,
        now_utc=now,
    ).unwrap()


def _make_cmd(batch_id: str, meter_serial: str = "M-100") -> DeviceCommand:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    return DeviceCommand.create(
        batch_id=batch_id,
        external_command_id=f"EXT-{meter_serial}",
        meter_serial=meter_serial,
        account_number="ACC-100",
        expires_at_utc=now + timedelta(hours=4),
    ).unwrap()


@pytest.mark.unit
async def test_rest_hes_adapter_returns_sync_terminal_on_http_200() -> None:
    conn = _make_conn(
        conn_id="ig_con_hes_rest",
        slug="landis-gyr-hes",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        vendor="landis_gyr",
        endpoint_url="https://hes.example.com/api",
    )
    http = _FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    headers={},
                    body_bytes=json.dumps(
                        {"ackId": "hes-cmd-1", "status": "SUCCEEDED", "detail": "Relay opened"}
                    ).encode(),
                    url="https://hes.example.com/api/commands",
                    attempts=1,
                )
            )
        ]
    )
    executor = _StubDeliveryExecutor()
    adapter = RestHesDeviceCommandAdapter(http_client=http, delivery_executor=executor)
    cmd = _make_cmd("ig_cmb_1")

    res = await adapter.dispatch_to_connection(
        connection=conn,
        batch_id="ig_cmb_1",
        command=cmd,
        hes_vendor="landis_gyr",
        hes_device_id="DEV-100",
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        correlation_id="cor-1",
        expires_at_utc=cmd.expires_at_utc,
    )
    assert res.is_ok
    out = res.unwrap()
    assert out.dispatch_mode is HesDispatchMode.SYNC_TERMINAL
    assert out.terminal_status is DeviceCommandStatus.SUCCEEDED
    assert out.outcome_reason_code is DisconnectReasonCode.HES_DISCONNECTED
    assert out.hes_command_id == "hes-cmd-1"
    assert out.delivery_ledger_id == "ig_dlv_000001"
    assert http.calls[0][1] == "https://hes.example.com/api/commands"


@pytest.mark.unit
async def test_rest_hes_adapter_returns_async_accepted_on_http_202() -> None:
    conn = _make_conn(
        conn_id="ig_con_hes_async",
        slug="itron-hes",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        vendor="itron",
        endpoint_url="https://hes.example.com/commands",
    )
    http = _FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=202,
                    headers={},
                    body_bytes=b'{"ackId":"itron-job-99"}',
                    url="https://hes.example.com/commands",
                    attempts=1,
                )
            )
        ]
    )
    adapter = RestHesDeviceCommandAdapter(
        http_client=http, delivery_executor=_StubDeliveryExecutor()
    )
    cmd = _make_cmd("ig_cmb_2")

    res = await adapter.dispatch_to_connection(
        connection=conn,
        batch_id="ig_cmb_2",
        command=cmd,
        hes_vendor="itron",
        hes_device_id="DEV-200",
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        correlation_id="cor-2",
        expires_at_utc=cmd.expires_at_utc,
    )
    assert res.is_ok
    out = res.unwrap()
    assert out.dispatch_mode is HesDispatchMode.ASYNC_ACCEPTED
    assert out.terminal_status is None
    assert out.hes_command_id == "itron-job-99"


@pytest.mark.unit
async def test_rest_hes_adapter_maps_sync_relay_fault_failure() -> None:
    conn = _make_conn(
        conn_id="ig_con_hes_fault",
        slug="lg-hes",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        vendor="landis_gyr",
        endpoint_url="https://hes.example.com",
    )
    http = _FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    headers={},
                    body_bytes=json.dumps(
                        {
                            "ackId": "hes-fault-1",
                            "status": "FAILED",
                            "reason_code": "RELAY_STUCK",
                            "detail": "Contactor jammed",
                        }
                    ).encode(),
                    url="https://hes.example.com/commands",
                    attempts=1,
                )
            )
        ]
    )
    adapter = RestHesDeviceCommandAdapter(
        http_client=http, delivery_executor=_StubDeliveryExecutor()
    )
    cmd = _make_cmd("ig_cmb_3")

    res = await adapter.dispatch_to_connection(
        connection=conn,
        batch_id="ig_cmb_3",
        command=cmd,
        hes_vendor="landis_gyr",
        hes_device_id="DEV-300",
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        correlation_id="cor-3",
        expires_at_utc=cmd.expires_at_utc,
    )
    assert res.is_ok
    out = res.unwrap()
    assert out.dispatch_mode is HesDispatchMode.SYNC_TERMINAL
    assert out.terminal_status is DeviceCommandStatus.FAILED
    assert out.outcome_reason_code is DisconnectReasonCode.FAILED_RELAY_FAULT


@pytest.mark.unit
async def test_rest_hes_adapter_cancels_command_on_connection() -> None:
    conn = _make_conn(
        conn_id="ig_con_hes_cancel",
        slug="lg-hes",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        vendor="landis_gyr",
        endpoint_url="https://hes.example.com",
    )
    http = _FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    headers={},
                    body_bytes=b'{"ackId":"cancel-1"}',
                    url="https://hes.example.com/commands/hes-cmd-77/cancel",
                    attempts=1,
                )
            )
        ]
    )
    adapter = RestHesDeviceCommandAdapter(
        http_client=http, delivery_executor=_StubDeliveryExecutor()
    )
    base_cmd = _make_cmd("ig_cmb_4")
    dispatched = base_cmd.mark_dispatched_async(
        hes_vendor="landis_gyr",
        hes_connection_id=conn.id,
        hes_transport=CommandTransport.REST,
        hes_device_id="DEV-400",
        hes_command_id="hes-cmd-77",
        hes_delivery_ledger_id="ig_dlv_1",
        dispatched_at_utc=datetime(2026, 6, 15, 10, 5, tzinfo=UTC),
    ).unwrap()

    res = await adapter.cancel_on_connection(
        connection=conn,
        batch_id="ig_cmb_4",
        command=dispatched,
        reason="TTL expired",
        correlation_id="cor-4",
    )
    assert res.is_ok
    assert res.unwrap().cancelled is True
    assert http.calls[0][1].endswith("/commands/hes-cmd-77/cancel")


@pytest.mark.unit
async def test_kafka_hes_adapter_publishes_dispatch() -> None:
    conn = _make_conn(
        conn_id="ig_con_hes_kafka",
        slug="siemens-kafka-hes",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.KAFKA,
        vendor="siemens",
        endpoint_url="kafka.internal:9092",
        public_config_json={"command_topic": "energy.hes.siemens.commands"},
    )
    pub = _FakeKafkaPublisher()
    adapter = KafkaHesDeviceCommandAdapter(publisher=pub, delivery_executor=_StubDeliveryExecutor())
    cmd = _make_cmd("ig_cmb_5")

    res = await adapter.dispatch_to_connection(
        connection=conn,
        batch_id="ig_cmb_5",
        command=cmd,
        hes_vendor="siemens",
        hes_device_id="DEV-500",
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        correlation_id="cor-5",
        expires_at_utc=cmd.expires_at_utc,
    )
    assert res.is_ok
    out = res.unwrap()
    assert out.hes_transport is CommandTransport.KAFKA
    assert out.dispatch_mode is HesDispatchMode.ASYNC_ACCEPTED
    assert len(pub.published) == 1
    assert pub.published[0][0] == "energy.hes.siemens.commands"


@pytest.mark.unit
async def test_kafka_hes_adapter_publishes_cancel() -> None:
    conn = _make_conn(
        conn_id="ig_con_hes_kafka_cancel",
        slug="siemens-kafka-hes",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.KAFKA,
        vendor="siemens",
        endpoint_url="kafka.internal:9092",
        public_config_json={"command_topic": "energy.hes.siemens.commands"},
    )
    pub = _FakeKafkaPublisher()
    adapter = KafkaHesDeviceCommandAdapter(publisher=pub, delivery_executor=_StubDeliveryExecutor())
    cmd = _make_cmd("ig_cmb_5c")

    cancel_res = await adapter.cancel_on_connection(
        connection=conn,
        batch_id="ig_cmb_5c",
        command=cmd,
        reason="Operator cancelled",
        correlation_id="cor-5c",
    )
    assert cancel_res.is_ok
    assert cancel_res.unwrap().cancelled is True
    assert len(pub.published) == 1


@pytest.mark.unit
async def test_connection_routed_hes_adapter_dispatches_by_protocol() -> None:
    rest_conn = _make_conn(
        conn_id="ig_con_rest",
        slug="lg-rest",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        vendor="landis_gyr",
        endpoint_url="https://hes.example.com",
    )
    kafka_conn = _make_conn(
        conn_id="ig_con_kafka",
        slug="siemens-kafka",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.KAFKA,
        vendor="siemens",
        endpoint_url="kafka.internal:9092",
        public_config_json={"command_topic": "energy.hes.siemens.commands"},
    )
    http = _FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=202,
                    headers={},
                    body_bytes=b'{"ackId":"rest-ack-1"}',
                    url="https://hes.example.com/commands",
                    attempts=1,
                )
            )
        ]
    )
    pub = _FakeKafkaPublisher()
    executor = _StubDeliveryExecutor()
    routed = ConnectionRoutedHesCommandAdapter(
        connection_repo=_FakeConnRepo((rest_conn, kafka_conn)),
        rest_adapter=RestHesDeviceCommandAdapter(http_client=http, delivery_executor=executor),
        kafka_adapter=KafkaHesDeviceCommandAdapter(publisher=pub, delivery_executor=executor),
    )

    cmd_rest = _make_cmd("ig_cmb_6", "M-REST")
    r1 = await routed.dispatch_device_command(
        batch_id="ig_cmb_6",
        command=cmd_rest,
        hes_vendor="landis_gyr",
        hes_device_id="DEV-R",
        hes_connection_id=rest_conn.id,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        correlation_id="cor-6",
        expires_at_utc=cmd_rest.expires_at_utc,
    )
    assert r1.is_ok and r1.unwrap().hes_transport is CommandTransport.REST

    cmd_kafka = _make_cmd("ig_cmb_6", "M-KAFKA")
    r2 = await routed.dispatch_device_command(
        batch_id="ig_cmb_6",
        command=cmd_kafka,
        hes_vendor="siemens",
        hes_device_id="DEV-K",
        hes_connection_id=kafka_conn.id,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        correlation_id="cor-6",
        expires_at_utc=cmd_kafka.expires_at_utc,
    )
    assert r2.is_ok and r2.unwrap().hes_transport is CommandTransport.KAFKA

    r_missing = await routed.dispatch_device_command(
        batch_id="ig_cmb_6",
        command=cmd_kafka,
        hes_vendor="unknown_vendor",
        hes_device_id="DEV-U",
        hes_connection_id=None,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        correlation_id="cor-6",
        expires_at_utc=cmd_kafka.expires_at_utc,
    )
    assert r_missing.is_err and isinstance(r_missing.unwrap_err(), NotFoundError)


@pytest.mark.unit
async def test_rest_cis_billing_adapter_parses_live_snapshots() -> None:
    erp_conn = _make_conn(
        conn_id="ig_con_sap",
        slug="sap-isu",
        category=ConnectionCategory.ERP,
        protocol=ConnectionProtocol.REST,
        vendor="sap_isu",
        endpoint_url="https://cis.example.com/api",
    )
    http = _FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    headers={},
                    body_bytes=json.dumps(
                        {
                            "accounts": [
                                {
                                    "account_number": "ACC-1",
                                    "is_paid_in_full": True,
                                    "is_life_support": False,
                                },
                                {
                                    "account_number": "ACC-2",
                                    "is_paid_in_full": False,
                                    "is_life_support": True,
                                },
                            ]
                        }
                    ).encode(),
                    url="https://cis.example.com/api/accounts/billing-status",
                    attempts=1,
                )
            )
        ]
    )
    adapter = RestCisBillingAdapter(
        connection_repo=_FakeConnRepo((erp_conn,)),
        http_client=http,
    )
    res = await adapter.fetch_billing_status(("ACC-1", "ACC-2"), correlation_id="cor-cis")
    assert res.is_ok
    snaps = res.unwrap()
    assert snaps["ACC-1"].is_paid_in_full is True
    assert snaps["ACC-2"].is_life_support is True
    assert snaps["ACC-2"].live_check_succeeded is True


@pytest.mark.unit
async def test_rest_cis_billing_adapter_fails_closed_when_missing_connection() -> None:
    adapter = RestCisBillingAdapter(
        connection_repo=_FakeConnRepo(()),
        http_client=_FakeHttpClient([]),
    )
    res = await adapter.fetch_billing_status(("ACC-1",), correlation_id="cor-cis-miss")
    assert res.is_err
    assert isinstance(res.unwrap_err(), TransientError)


@pytest.mark.unit
async def test_mdm_callback_adapter_delivers_webhook_payload() -> None:
    http = _FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    headers={},
                    body_bytes=b'{"ackId":"mdm-cb-1"}',
                    url="https://mdm.example.com/callbacks",
                    attempts=1,
                )
            )
        ]
    )
    mdm_conn = _make_conn(
        conn_id="ig_con_mdm_cb",
        slug="oracle_mdm",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.REST,
        vendor="oracle_mdm",
        endpoint_url="https://mdm.example.com",
    )
    adapter = MdmCommandCallbackAdapter(
        connection_repo=_FakeConnRepo((mdm_conn,)),
        http_client=http,
        delivery_executor=_StubDeliveryExecutor(),
    )
    batch = _make_batch()
    cmd = _make_cmd(batch.id)
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(cmd,),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-final:1",
        correlation_id="cor-cb-1",
    )
    assert res.is_ok
    assert res.unwrap().external_ack_id == "mdm-cb-1"
    sent_payload = json.loads(http.calls[0][3].decode())
    assert sent_payload["event_kind"] == "AGGREGATED_FINAL"
    assert sent_payload["cancelled_count"] == 0
    assert len(sent_payload["commands"]) == 1


@pytest.mark.unit
async def test_mdm_callback_adapter_blocks_untrusted_callback_origin() -> None:
    mdm_conn = _make_conn(
        conn_id="ig_con_mdm_cb2",
        slug="oracle_mdm",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.REST,
        vendor="oracle_mdm",
        endpoint_url="https://trusted-mdm.example.com",
    )
    http = _FakeHttpClient([])
    adapter = MdmCommandCallbackAdapter(
        connection_repo=_FakeConnRepo((mdm_conn,)),
        http_client=http,
        delivery_executor=_StubDeliveryExecutor(),
    )
    batch = _make_batch()
    cmd = _make_cmd(batch.id)
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(cmd,),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-evil:1",
        correlation_id="cor-cb-evil",
    )
    assert res.is_err
    assert res.unwrap_err().code == "MDM_CALLBACK_ORIGIN_MISMATCH"
    assert http.calls == []


@pytest.mark.unit
async def test_rest_hes_adapter_preserves_no_relay_failure_on_idempotent_replay() -> None:
    conn = _make_conn(
        conn_id="ig_con_hes_norelay",
        slug="itron-hes",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        vendor="itron",
        endpoint_url="https://hes.example.com",
    )
    http = _FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    headers={},
                    body_bytes=json.dumps(
                        {
                            "hes_command_id": "itron-nr-1",
                            "status": "FAILED",
                            "reason_code": "NO_RELAY",
                            "detail": "No physical disconnect relay",
                        }
                    ).encode(),
                    url="https://hes.example.com/commands",
                    attempts=1,
                )
            )
        ]
    )
    executor = _StubDeliveryExecutor()
    adapter = RestHesDeviceCommandAdapter(http_client=http, delivery_executor=executor)
    cmd = _make_cmd("ig_cmb_nr")

    first = (
        await adapter.dispatch_to_connection(
            connection=conn,
            batch_id="ig_cmb_nr",
            command=cmd,
            hes_vendor="itron",
            hes_device_id="DEV-NR",
            command_type=DeviceCommandType.REMOTE_DISCONNECT,
            correlation_id="cor-nr",
            expires_at_utc=cmd.expires_at_utc,
        )
    ).unwrap()
    assert first.hes_command_id == "itron-nr-1"
    assert first.terminal_status is DeviceCommandStatus.FAILED
    assert first.outcome_reason_code is DisconnectReasonCode.REJECTED_NO_DISCONNECT_RELAY

    replay = (
        await adapter.dispatch_to_connection(
            connection=conn,
            batch_id="ig_cmb_nr",
            command=cmd,
            hes_vendor="itron",
            hes_device_id="DEV-NR",
            command_type=DeviceCommandType.REMOTE_DISCONNECT,
            correlation_id="cor-nr",
            expires_at_utc=cmd.expires_at_utc,
        )
    ).unwrap()
    assert replay.was_idempotent_replay is True
    assert replay.terminal_status is DeviceCommandStatus.FAILED
    assert replay.outcome_reason_code is DisconnectReasonCode.REJECTED_NO_DISCONNECT_RELAY


@pytest.mark.unit
async def test_mdm_callback_adapter_delivers_kafka_payload() -> None:
    pub = _FakeKafkaPublisher()
    mdm_kafka = ConnectionSpec.create(
        slug="oracle_mdm",
        name="Oracle MDM Kafka",
        category=ConnectionCategory.MDM,
        vendor="oracle_mdm",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="redpanda:9092",
        auth_type=ConnectionAuthType.NONE,
        public_config_json={"callback_topic": "energy.mdm.callbacks"},
    ).unwrap()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=_FakeConnRepo((mdm_kafka,)),
        http_client=_FakeHttpClient([]),
        delivery_executor=_StubDeliveryExecutor(),
        kafka_publisher=pub,
    )
    batch = _make_batch(
        response_mode=CommandResponseMode.STREAMING,
        callback_transport=CommandTransport.KAFKA,
        callback_target="energy.mdm.callbacks",
    )
    cmd = _make_cmd(batch.id)
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(cmd,),
        event_kind="COMMAND_RESULT",
        idempotency_key="mdm-cb-kafka:1",
        correlation_id="cor-cb-k",
    )
    assert res.is_ok
    assert len(pub.published) == 1
    assert pub.published[0][0] == "energy.mdm.callbacks"


@pytest.mark.unit
async def test_mdm_callback_adapter_blocks_unallowlisted_kafka_topic() -> None:
    pub = _FakeKafkaPublisher()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=_FakeConnRepo(()),
        http_client=_FakeHttpClient([]),
        delivery_executor=_StubDeliveryExecutor(),
        kafka_publisher=pub,
    )
    for evil_topic in ("energy.hes.commands.landis_gyr", "memory://internal-bus"):
        batch = _make_batch(
            callback_transport=CommandTransport.KAFKA,
            callback_target=evil_topic,
        )
        res = await adapter.deliver_command_callback(
            batch=batch,
            commands=(_make_cmd(batch.id),),
            event_kind="AGGREGATED_FINAL",
            idempotency_key=f"evil:{evil_topic}",
            correlation_id="cor-evil",
        )
        assert res.is_err
        assert res.unwrap_err().code == "MDM_CALLBACK_TOPIC_NOT_ALLOWED"
    assert pub.published == []


@pytest.mark.unit
async def test_mdm_callback_adapter_blocks_non_mdm_connection_credential_theft() -> None:
    sap_conn = ConnectionSpec.create(
        slug="sap-isu",
        name="SAP IS-U",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap-isu.internal",
        auth_type=ConnectionAuthType.API_KEY,
        secret_ref="sap_secret",
    ).unwrap()
    mdm_conn = ConnectionSpec.create(
        slug="oracle_mdm",
        name="Oracle MDM",
        category=ConnectionCategory.MDM,
        vendor="oracle_mdm",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://mdm.example.com",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    http = _FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    body_bytes=b'{"ackId":"a"}',
                    headers={},
                    url="https://sap-isu.internal/admin",
                    attempts=1,
                )
            )
        ]
    )
    adapter = MdmCommandCallbackAdapter(
        connection_repo=_FakeConnRepo((sap_conn, mdm_conn)),
        http_client=http,
        delivery_executor=_StubDeliveryExecutor(),
    )
    batch = replace(
        _make_batch(callback_target="https://sap-isu.internal/admin"),
        source_system="sap-isu",
    )
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(_make_cmd(batch.id),),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="confused-deputy:1",
        correlation_id="cor-cd",
    )
    assert res.is_err
    assert res.unwrap_err().code == "MDM_CALLBACK_ORIGIN_MISMATCH"
    assert http.calls == []


@pytest.mark.unit
async def test_mdm_callback_adapter_rejects_malformed_origin_urls() -> None:
    mdm_conn = ConnectionSpec.create(
        slug="oracle_mdm",
        name="Oracle MDM",
        category=ConnectionCategory.MDM,
        vendor="oracle_mdm",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://mdm.example.com",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=_FakeConnRepo((mdm_conn,)),
        http_client=_FakeHttpClient([]),
        delivery_executor=_StubDeliveryExecutor(),
    )
    for bad_url in (
        "https://mdm.example.com:99999/cb",
        "https://user:pass@mdm.example.com/cb",
    ):
        batch = _make_batch(callback_target=bad_url)
        res = await adapter.deliver_command_callback(
            batch=batch,
            commands=(),
            event_kind="AGGREGATED_FINAL",
            idempotency_key=f"bad-url:{bad_url}",
            correlation_id="cor-bad",
        )
        assert res.is_err
        assert res.unwrap_err().code == "INVALID_MDM_CALLBACK_URL"


@pytest.mark.unit
async def test_rest_cis_billing_enforces_explicit_role_strict_booleans() -> None:
    erp_assets = ConnectionSpec.create(
        slug="sap-isu-assets",
        name="SAP Assets",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap-assets.example.com",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    erp_cis = ConnectionSpec.create(
        slug="sap-isu-cis",
        name="SAP CIS",
        category=ConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap-cis.example.com",
        auth_type=ConnectionAuthType.NONE,
        public_config_json={"role": "cis"},
    ).unwrap()
    http_bad_bool = _FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=200,
                    body_bytes=json.dumps(
                        {"accounts": [{"account_number": "A-1", "is_paid_in_full": "false"}]}
                    ).encode(),
                    headers={},
                    url="https://sap-cis.example.com/accounts/billing-status",
                    attempts=1,
                )
            )
        ]
    )
    adapter = RestCisBillingAdapter(
        connection_repo=_FakeConnRepo((erp_assets, erp_cis)),
        http_client=http_bad_bool,
    )
    res = await adapter.fetch_billing_status(account_numbers=("A-1",), correlation_id="cor-cis")
    assert res.is_err
    assert res.unwrap_err().code == "CIS_BILLING_INVALID_RESPONSE"
    assert http_bad_bool.calls[0][1].startswith("https://sap-cis.example.com")


@pytest.mark.unit
async def test_mdm_callback_adapter_returns_not_found_without_target() -> None:
    adapter = MdmCommandCallbackAdapter(
        connection_repo=_FakeConnRepo(()),
        http_client=_FakeHttpClient([]),
        delivery_executor=_StubDeliveryExecutor(),
    )
    batch = _make_batch(callback_target=None)
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-missing",
        correlation_id="cor-miss",
    )
    assert res.is_err
    assert isinstance(res.unwrap_err(), NotFoundError)


@pytest.mark.unit
async def test_kafka_hes_adapter_forwards_connection_on_dispatch_cancel() -> None:
    hes_conn = _make_conn(
        conn_id="ig_conn_hes_ext",
        slug="itron-kafka-hes",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.KAFKA,
        vendor="itron",
        endpoint_url="hes-kafka.utility.example:9093",
        public_config_json={"command_topic": "itron.hes.commands"},
    )
    pub = _FakeKafkaPublisher()
    adapter = KafkaHesDeviceCommandAdapter(
        publisher=pub,
        delivery_executor=_StubDeliveryExecutor(),
    )
    cmd = _make_cmd("ig_cmdb_1", "M-100")
    disp_res = await adapter.dispatch_to_connection(
        connection=hes_conn,
        batch_id="ig_cmdb_1",
        command=cmd,
        hes_vendor="itron",
        hes_device_id="DEV-1",
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        correlation_id="cor-ext-1",
        expires_at_utc=datetime(2026, 6, 15, 12, 0, tzinfo=UTC),
    )
    assert disp_res.is_ok
    cancel_res = await adapter.cancel_on_connection(
        connection=hes_conn,
        batch_id="ig_cmdb_1",
        command=cmd,
        reason="expired",
        correlation_id="cor-ext-2",
    )
    assert cancel_res.is_ok
    assert pub.connections == [hes_conn, hes_conn]


@pytest.mark.unit
async def test_mdm_callback_kafka_fails_closed_when_slug_connection_inactive() -> None:
    inactive_conn = _make_conn(
        conn_id="ig_conn_mdm_disabled",
        slug="oracle_mdm",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.KAFKA,
        vendor="oracle_mdm",
        endpoint_url="mdm-kafka.utility.example:9093",
        status=ConnectionStatus.DISABLED,
    )
    pub = _FakeKafkaPublisher()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=_FakeConnRepo((inactive_conn,)),
        http_client=_FakeHttpClient([]),
        delivery_executor=_StubDeliveryExecutor(),
        kafka_publisher=pub,
    )
    batch = _make_batch(
        callback_transport=CommandTransport.KAFKA,
        callback_target=None,
    )
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-inactive",
        correlation_id="cor-inactive",
    )
    assert res.is_err
    assert res.unwrap_err().code == "BROKER_CONNECTION_INACTIVE"
    assert pub.published == []


@pytest.mark.unit
async def test_mdm_callback_kafka_fails_closed_when_multiple_active_ambiguous() -> None:
    mdm_a = _make_conn(
        conn_id="ig_conn_mdm_a",
        slug="mdm-east",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.KAFKA,
        vendor="oracle_mdm",
        endpoint_url="mdm-east.utility.example:9093",
    )
    mdm_b = _make_conn(
        conn_id="ig_conn_mdm_b",
        slug="mdm-west",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.KAFKA,
        vendor="oracle_mdm",
        endpoint_url="mdm-west.utility.example:9093",
    )
    pub = _FakeKafkaPublisher()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=_FakeConnRepo((mdm_a, mdm_b)),
        http_client=_FakeHttpClient([]),
        delivery_executor=_StubDeliveryExecutor(),
        kafka_publisher=pub,
    )
    batch = _make_batch(
        callback_transport=CommandTransport.KAFKA,
        callback_target=None,
    )
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-ambiguous",
        correlation_id="cor-ambiguous",
    )
    assert res.is_err
    assert res.unwrap_err().code == "AMBIGUOUS_MDM_KAFKA_CONNECTION"
    assert pub.published == []


@pytest.mark.unit
async def test_mdm_callback_kafka_forwards_active_connection_to_publisher() -> None:
    mdm_conn = _make_conn(
        conn_id="ig_conn_mdm_active",
        slug="oracle_mdm",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.KAFKA,
        vendor="oracle_mdm",
        endpoint_url="mdm-kafka.utility.example:9093",
        public_config_json={"callback_topic": "mdm.disconnect.results"},
    )
    pub = _FakeKafkaPublisher()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=_FakeConnRepo((mdm_conn,)),
        http_client=_FakeHttpClient([]),
        delivery_executor=_StubDeliveryExecutor(),
        kafka_publisher=pub,
    )
    batch = _make_batch(
        callback_transport=CommandTransport.KAFKA,
        callback_target="mdm.disconnect.results",
    )
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-active",
        correlation_id="cor-active",
    )
    assert res.is_ok
    assert pub.connections == [mdm_conn]


@pytest.mark.unit
async def test_mdm_callback_kafka_defaults_topic_to_connection_callback_topic() -> None:
    mdm_conn = _make_conn(
        conn_id="ig_conn_mdm_default_topic",
        slug="oracle_mdm",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.KAFKA,
        vendor="oracle_mdm",
        endpoint_url="mdm-kafka.utility.example:9093",
        public_config_json={"callback_topic": "mdm.custom.callbacks"},
    )
    pub = _FakeKafkaPublisher()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=_FakeConnRepo((mdm_conn,)),
        http_client=_FakeHttpClient([]),
        delivery_executor=_StubDeliveryExecutor(),
        kafka_publisher=pub,
    )
    batch = _make_batch(
        callback_transport=CommandTransport.KAFKA,
        callback_target=None,
    )
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-default-topic",
        correlation_id="cor-default-topic",
    )
    assert res.is_ok
    assert pub.published[0][0] == "mdm.custom.callbacks"
    assert pub.connections == [mdm_conn]


@pytest.mark.unit
async def test_mdm_callback_kafka_fails_closed_on_single_active_vendor_mismatch() -> None:
    other_mdm = _make_conn(
        conn_id="ig_conn_other_mdm",
        slug="itron-mdm-kafka",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.KAFKA,
        vendor="itron_ee",
        endpoint_url="itron-mdm.utility.example:9093",
    )
    pub = _FakeKafkaPublisher()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=_FakeConnRepo((other_mdm,)),
        http_client=_FakeHttpClient([]),
        delivery_executor=_StubDeliveryExecutor(),
        kafka_publisher=pub,
    )
    batch = _make_batch(
        callback_transport=CommandTransport.KAFKA,
        callback_target=None,
    )
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-mismatch",
        correlation_id="cor-mismatch",
    )
    assert res.is_err
    assert res.unwrap_err().code == "MDM_KAFKA_CONNECTION_MISMATCH"
    assert pub.published == []


@pytest.mark.unit
async def test_mdm_callback_kafka_fails_closed_when_all_non_matching_connections_inactive() -> None:
    inactive_other = _make_conn(
        conn_id="ig_conn_mdm_other_disabled",
        slug="mdm-east",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.KAFKA,
        vendor="oracle_mdm",
        endpoint_url="mdm-east.utility.example:9093",
        status=ConnectionStatus.DISABLED,
    )
    pub = _FakeKafkaPublisher()
    adapter = MdmCommandCallbackAdapter(
        connection_repo=_FakeConnRepo((inactive_other,)),
        http_client=_FakeHttpClient([]),
        delivery_executor=_StubDeliveryExecutor(),
        kafka_publisher=pub,
    )
    batch = _make_batch(
        callback_transport=CommandTransport.KAFKA,
        callback_target=None,
    )
    res = await adapter.deliver_command_callback(
        batch=batch,
        commands=(),
        event_kind="AGGREGATED_FINAL",
        idempotency_key="mdm-cb-all-inactive",
        correlation_id="cor-all-inactive",
    )
    assert res.is_err
    assert res.unwrap_err().code == "BROKER_CONNECTION_INACTIVE"
    assert pub.published == []
