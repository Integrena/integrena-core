"""Hexagonal outbound Energy connector ports and validated immutable DTOs."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from connections.domain import ConnectionSpec
from delivery_ledger.domain import DeliveryReceipt, DeliveryTransportFailure
from energy_canonical import (
    CommandTransport,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    HesDispatchMode,
    HesVendor,
    MeterAsset,
    MeterBillingStatusSnapshot,
    MeterEvent,
    MeterHesBinding,
    ServiceOrder,
    WorkOrder,
)
from http_client.ports import HttpTransportFailure
from seedwork import DomainError, Result, is_valid_sha256


def to_delivery_failure(
    failure: HttpTransportFailure,
    *,
    outbound_payload_uri: str | None = None,
) -> DeliveryTransportFailure:
    """Explicitly translate an HTTP/SOAP transport failure into a DeliveryTransportFailure."""
    return DeliveryTransportFailure(
        error=failure.error,
        http_status_code=failure.http_status_code,
        response_payload_json=failure.response_payload_json,
        is_retryable=failure.is_retryable,
        retry_after_seconds=failure.retry_after_seconds,
        outbound_payload_uri=(
            outbound_payload_uri
            if outbound_payload_uri is not None
            else failure.outbound_payload_uri
        ),
    )


def _require_aware(dt: datetime, name: str) -> None:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware UTC")


@dataclass(frozen=True)
class HesSliceDispatchSpec:
    """Typed specification for dispatching an interval/billing extract slice to a vendor HES."""

    slice_id: str
    job_id: str
    correlation_id: str
    hes_vendor: HesVendor | str
    hes_endpoint_key: str
    meter_serials: tuple[str, ...]
    range_start_utc: datetime
    range_end_utc: datetime
    callback_url: str | None = None
    idempotency_key: str | None = None

    def __post_init__(self) -> None:
        if (
            not self.slice_id.strip()
            or not self.job_id.strip()
            or not self.correlation_id.strip()
            or not self.hes_endpoint_key.strip()
        ):
            raise ValueError(
                "slice_id, job_id, correlation_id, and hes_endpoint_key must be non-empty"
            )
        if not self.meter_serials or any(not m.strip() for m in self.meter_serials):
            raise ValueError("meter_serials must be a non-empty tuple of non-blank serials")
        _require_aware(self.range_start_utc, "range_start_utc")
        _require_aware(self.range_end_utc, "range_end_utc")
        if self.range_end_utc <= self.range_start_utc:
            raise ValueError("range_end_utc must be strictly greater than range_start_utc")


@dataclass(frozen=True)
class HesDispatchAck:
    """Acknowledgment returned by an external HES upon accepting an extract or device command."""

    vendor_key: str
    external_request_id: str
    accepted_at_utc: datetime
    http_status_code: int
    delivery_ledger_id: str | None = None
    was_idempotent_replay: bool = False


@dataclass(frozen=True)
class DeviceControlCommand:
    """Typed remote smart-meter command (disconnect, reconnect, on-demand read, ping)."""

    command_id: str
    correlation_id: str
    hes_vendor: HesVendor | str
    hes_endpoint_key: str
    meter_serial: str
    hes_device_id: str
    command_type: DeviceCommandType
    requested_at_utc: datetime
    reason: str = ""
    idempotency_key: str | None = None

    def __post_init__(self) -> None:
        if (
            not self.command_id.strip()
            or not self.correlation_id.strip()
            or not self.hes_endpoint_key.strip()
            or not self.meter_serial.strip()
            or not self.hes_device_id.strip()
        ):
            raise ValueError(
                "command_id, correlation_id, hes_endpoint_key, meter_serial, and hes_device_id must be non-empty"
            )
        _require_aware(self.requested_at_utc, "requested_at_utc")


class HesConnectorPort(Protocol):
    """Outbound Head-End System command adapter (REST, MultiSpeak SOAP, EnergyIP, ZONOS)."""

    @property
    def vendor_key(self) -> str: ...

    async def dispatch_interval_extract(
        self,
        slice_spec: HesSliceDispatchSpec,
    ) -> Result[HesDispatchAck, DomainError]: ...

    async def send_device_command(
        self,
        command: DeviceControlCommand,
    ) -> Result[HesDispatchAck, DomainError]: ...


@dataclass(frozen=True)
class BatchDeliveryMetadata:
    """Metadata describing a canonical Silver batch being delivered to an MDM."""

    batch_id: str
    hes_vendor: str
    record_count: int
    payload_sha256: str
    correlation_id: str | None = None
    silver_uri: str | None = None
    extra_headers: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        if not self.batch_id.strip() or not self.hes_vendor.strip():
            raise ValueError("batch_id and hes_vendor must be non-empty")
        if isinstance(self.record_count, bool) or self.record_count < 0:
            raise ValueError("record_count must be >= 0")
        normalized_sha = self.payload_sha256.strip().lower()
        if not is_valid_sha256(normalized_sha):
            raise ValueError("payload_sha256 must be a 64-character hex SHA-256 digest")
        object.__setattr__(self, "payload_sha256", normalized_sha)


class MdmEgressPort(Protocol):
    """Protocol-aware delivery of Silver Canonical batches to MDM (Oracle MDM / Itron EE)."""

    @property
    def target_system(self) -> str: ...

    async def deliver_silver_batch(
        self,
        *,
        payload_bytes: bytes,
        idempotency_key: str,
        metadata: BatchDeliveryMetadata,
    ) -> Result[DeliveryReceipt, DomainError]: ...


@dataclass(frozen=True)
class ErpSyncResult:
    """Outcome of synchronizing a canonical transactional entity to an ERP/CIS (e.g. SAP IS-U)."""

    delivery_receipt: DeliveryReceipt | None = None
    external_entity_id: str | None = None
    payload_sha256: str = ""
    skipped_unchanged: bool = False


class ErpConnectorPort(Protocol):
    """Outbound ERP/CIS transactional sync adapter (SAP IS-U, Oracle CC&B, Maximo)."""

    @property
    def target_system(self) -> str: ...

    async def sync_service_order(
        self,
        order: ServiceOrder,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
    ) -> Result[ErpSyncResult, DomainError]: ...

    async def sync_work_order(
        self,
        order: WorkOrder,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
    ) -> Result[ErpSyncResult, DomainError]: ...

    async def sync_meter_asset(
        self,
        asset: MeterAsset,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
        correlation_id: str | None = None,
        hes_binding: MeterHesBinding | None = None,
    ) -> Result[ErpSyncResult, DomainError]: ...


@dataclass(frozen=True)
class OutageAlertReceipt:
    """Receipt from publishing real-time outage or feeder cluster alerts to OMS."""

    delivery_ledger_id: str
    idempotency_key: str
    target_system: str
    published_count: int
    external_ack_id: str | None = None
    was_idempotent_replay: bool = False


class OmsPublisherPort(Protocol):
    """Low-latency Outage Management System publisher."""

    @property
    def target_system(self) -> str: ...

    async def publish_outages(
        self,
        outages: tuple[MeterEvent, ...],
        *,
        idempotency_key: str,
        correlation_id: str | None = None,
        cluster_ref_id: str | None = None,
    ) -> Result[OutageAlertReceipt, DomainError]: ...


class CommandMessagePublisherPort(Protocol):
    """Broker-agnostic JSON message publisher for Kafka HES commands & MDM callbacks.

    Satisfied by a thin adapter over ``platform/pubsub`` at the worker Composition Root so
    ``energy_connectors`` stays decoupled from broker client SDKs.
    """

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
    ) -> Result[str, DomainError]: ...


@dataclass(frozen=True)
class HesCommandDispatchResult:
    """Typed result returned when dispatching a remote meter command to a vendor HES."""

    hes_vendor: str
    hes_connection_id: str | None
    hes_transport: CommandTransport
    hes_command_id: str
    dispatch_mode: HesDispatchMode
    dispatched_at_utc: datetime
    terminal_status: DeviceCommandStatus | None = None
    outcome_reason_code: DisconnectReasonCode | None = None
    outcome_detail: str | None = None
    delivery_ledger_id: str | None = None
    was_idempotent_replay: bool = False

    def __post_init__(self) -> None:
        if not self.hes_vendor.strip() or not self.hes_command_id.strip():
            raise ValueError("hes_vendor and hes_command_id must be non-empty")
        _require_aware(self.dispatched_at_utc, "dispatched_at_utc")


@dataclass(frozen=True)
class HesCommandCancelResult:
    """Best-effort HES command cancellation receipt on TTL expiry or operator cancel."""

    hes_vendor: str
    hes_command_id: str
    cancelled: bool
    detail: str
    delivery_ledger_id: str | None = None


class HesDeviceCommandPort(Protocol):
    """Transport-agnostic HES remote device command dispatcher (Sync REST, Async REST, Kafka)."""

    async def dispatch_device_command(
        self,
        *,
        batch_id: str,
        command: DeviceCommand,
        hes_vendor: str,
        hes_device_id: str,
        hes_connection_id: str | None,
        command_type: DeviceCommandType,
        correlation_id: str,
        expires_at_utc: datetime,
    ) -> Result[HesCommandDispatchResult, DomainError]: ...

    async def cancel_device_command(
        self,
        *,
        batch_id: str,
        command: DeviceCommand,
        reason: str,
        correlation_id: str,
    ) -> Result[HesCommandCancelResult, DomainError]: ...


class CisBillingPort(Protocol):
    """Live CIS / Billing status check port (SAP IS-U / Oracle CC&B) — fail-closed."""

    async def fetch_billing_status(
        self,
        account_numbers: tuple[str, ...],
        *,
        correlation_id: str,
    ) -> Result[dict[str, MeterBillingStatusSnapshot], DomainError]: ...


class MdmCommandCallbackPort(Protocol):
    """Idempotent outbound MDM command callback publisher (REST Webhook or Kafka)."""

    async def deliver_command_callback(
        self,
        *,
        batch: DeviceCommandBatch,
        commands: tuple[DeviceCommand, ...],
        event_kind: str,
        idempotency_key: str,
        correlation_id: str,
    ) -> Result[DeliveryReceipt, DomainError]: ...
