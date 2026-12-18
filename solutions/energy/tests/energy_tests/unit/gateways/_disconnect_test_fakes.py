"""Shared typed fakes and builders for disconnect command adapter unit tests."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime, timedelta

from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionStatus,
    JsonMessagePublisherPort,
)
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryReceipt,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from energy.entities.models import (
    CommandResponseMode,
    CommandTransport,
    ConnectionCategory,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandType,
)
from http_client import HttpClientPort, HttpResponseSnapshot
from seedwork import DomainError, JsonDict, NotFoundError, Result, TransientError


class FakeConnectionRepo:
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


class StubDeliveryExecutor:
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


class FakeHttpClient(HttpClientPort):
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


class FakeKafkaPublisher(JsonMessagePublisherPort):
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


def make_conn(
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


def make_batch(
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


def make_cmd(batch_id: str, meter_serial: str = "M-100") -> DeviceCommand:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    return DeviceCommand.create(
        batch_id=batch_id,
        external_command_id=f"EXT-{meter_serial}",
        meter_serial=meter_serial,
        account_number="ACC-100",
        expires_at_utc=now + timedelta(hours=4),
    ).unwrap()
