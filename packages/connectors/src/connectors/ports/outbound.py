"""Hexagonal outbound connector ports, transport Protocols, and validated immutable DTOs."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from canonical import (
    DeliverySourceRefType,
    DeliveryTransport,
    DeviceCommandType,
    HesVendor,
    MeterAsset,
    MeterHesBinding,
    OutageRecord,
    ServiceOrder,
    WorkOrder,
)
from security import scrub_headers
from seedwork import DomainError, JsonDict, Result


def _is_valid_sha256(value: str) -> bool:
    return len(value) == 64 and all(ch in "0123456789abcdef" for ch in value)


def _require_aware(dt: datetime, name: str) -> None:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware UTC")


class SftpTransferError(Exception):
    """Typed infrastructure error raised by SFTP transfer adapters (e.g. asyncssh)."""


@dataclass(frozen=True)
class HttpResponseSnapshot:
    """Immutable HTTP response snapshot returned by ``HttpClientPort``."""

    status_code: int
    headers: dict[str, str]
    body_bytes: bytes
    url: str
    attempts: int
    retry_after_seconds: float | None = None

    @property
    def text(self) -> str:
        return self.body_bytes.decode("utf-8", errors="replace")

    def scrubbed_headers(self) -> dict[str, str]:
        return scrub_headers(self.headers)


class HttpClientPort(Protocol):
    """Hexagonal outbound HTTP client port injected into connectors (zero concrete coupling)."""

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
    ) -> Result[HttpResponseSnapshot, DomainError]: ...


class SoapVersion(StrEnum):
    """Supported SOAP envelope protocol versions."""

    SOAP_1_1 = "1.1"
    SOAP_1_2 = "1.2"


@dataclass(frozen=True)
class SoapElement:
    """Immutable recursive XML element DTO supporting nested MultiSpeak / SOAP structures."""

    tag: str
    text: str | None = None
    attributes: tuple[tuple[str, str], ...] = ()
    children: tuple[SoapElement, ...] = ()
    namespace: str | None = None

    def __post_init__(self) -> None:
        if not self.tag or not self.tag.strip():
            raise ValueError("SoapElement.tag must be non-empty")


@dataclass(frozen=True)
class SoapFault:
    """Structured SOAP 1.1 / 1.2 fault extracted from a SOAP response envelope."""

    code: str
    reason: str
    detail: str | None = None


@dataclass(frozen=True)
class SoapResponse:
    """Parsed XXE-safe SOAP response containing the body element and raw envelope bytes."""

    status_code: int
    body_xml: str
    raw_envelope_bytes: bytes
    headers: dict[str, str]


class SoapClientPort(Protocol):
    """Hexagonal outbound SOAP client port injected into SOAP connectors."""

    @property
    def soap_version(self) -> SoapVersion: ...

    async def invoke(
        self,
        *,
        endpoint_url: str,
        service_namespace: str,
        operation_name: str,
        body_fields: Mapping[str, str] | None = None,
        body_elements: tuple[SoapElement, ...] = (),
        custom_headers: tuple[SoapElement, ...] = (),
        soap_action: str | None = None,
        extra_headers: Mapping[str, str] | None = None,
    ) -> Result[SoapResponse, DomainError]: ...

    async def invoke_detailed(
        self,
        *,
        endpoint_url: str,
        service_namespace: str,
        operation_name: str,
        body_fields: Mapping[str, str] | None = None,
        body_elements: tuple[SoapElement, ...] = (),
        custom_headers: tuple[SoapElement, ...] = (),
        soap_action: str | None = None,
        extra_headers: Mapping[str, str] | None = None,
    ) -> Result[SoapResponse, DeliveryTransportFailure]: ...


@dataclass(frozen=True)
class DeliveryExecutionRequest:
    """Typed Phase 1 delivery request captured in delivery_ledger before calling an external system."""

    idempotency_key: str
    target_system: str
    transport: DeliveryTransport
    source_ref_type: DeliverySourceRefType
    source_ref_id: str
    record_count: int
    payload_bytes: bytes
    correlation_id: str | None = None
    request_payload_json: JsonDict | None = None
    outbound_payload_uri: str | None = None
    payload_extension: str = "json"


@dataclass(frozen=True)
class DeliveryTransportOutcome:
    """Typed successful response returned by the transport send callback during Phase 2."""

    http_status_code: int | None = None
    external_ack_id: str | None = None
    response_payload_json: JsonDict | None = None
    outbound_payload_uri: str | None = None


@dataclass(frozen=True)
class DeliveryTransportFailure:
    """Typed failed transport outcome preserving HTTP status, scrubbed body, and retryability."""

    error: DomainError
    http_status_code: int | None = None
    response_payload_json: JsonDict | None = None
    is_retryable: bool = False
    retry_after_seconds: float | None = None
    outbound_payload_uri: str | None = None


class DeliveryExecutorPort(Protocol):
    """Hexagonal Two-Phase Delivery Ledger executor port injected into connectors."""

    async def execute(
        self,
        request: DeliveryExecutionRequest,
        send_fn: Callable[
            [], Awaitable[Result[DeliveryTransportOutcome, DeliveryTransportFailure]]
        ],
    ) -> Result[DeliveryReceipt, DomainError]: ...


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
        if not _is_valid_sha256(normalized_sha):
            raise ValueError("payload_sha256 must be a 64-character hex SHA-256 digest")
        object.__setattr__(self, "payload_sha256", normalized_sha)


@dataclass(frozen=True)
class DeliveryReceipt:
    """Receipt returned after an idempotent outbound delivery to MDM, HES, OMS, or ERP."""

    delivery_ledger_id: str
    idempotency_key: str
    target_system: str
    transport: DeliveryTransport
    external_ack_id: str | None
    http_status_code: int | None
    was_idempotent_replay: bool = False
    outbound_payload_uri: str | None = None
    delivered_at_utc: datetime | None = None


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
        outages: tuple[OutageRecord, ...],
        *,
        idempotency_key: str,
        correlation_id: str | None = None,
        cluster_ref_id: str | None = None,
    ) -> Result[OutageAlertReceipt, DomainError]: ...


class ClaimCheckMode(StrEnum):
    """Transport payload mode chosen by ClaimCheckRouter."""

    INLINE = "INLINE"
    OBJECT_STORAGE_CLAIM_CHECK = "OBJECT_STORAGE_CLAIM_CHECK"


@dataclass(frozen=True)
class ClaimCheckEnvelope:
    """Routed payload envelope carrying either inline bytes or a verified Object Storage URI."""

    mode: ClaimCheckMode
    payload_sha256: str
    payload_bytes_length: int
    inline_bytes: bytes | None = None
    claim_check_uri: str | None = None
    content_type: str = "application/json"
    metadata: JsonDict = field(default_factory=dict)

    def __post_init__(self) -> None:
        normalized_sha = self.payload_sha256.strip().lower()
        if not _is_valid_sha256(normalized_sha):
            raise ValueError("payload_sha256 must be a 64-character hex SHA-256 digest")
        object.__setattr__(self, "payload_sha256", normalized_sha)
        if isinstance(self.payload_bytes_length, bool) or self.payload_bytes_length < 0:
            raise ValueError("payload_bytes_length must be >= 0")
        if self.mode is ClaimCheckMode.INLINE:
            if self.inline_bytes is None:
                raise ValueError("INLINE ClaimCheckEnvelope requires inline_bytes")
            if self.claim_check_uri is not None:
                raise ValueError("INLINE ClaimCheckEnvelope must not set claim_check_uri")
        else:
            if not self.claim_check_uri or not self.claim_check_uri.strip():
                raise ValueError(
                    "OBJECT_STORAGE_CLAIM_CHECK ClaimCheckEnvelope requires claim_check_uri"
                )
            if self.inline_bytes is not None:
                raise ValueError(
                    "OBJECT_STORAGE_CLAIM_CHECK ClaimCheckEnvelope must not set inline_bytes"
                )


class ClaimCheckPort(Protocol):
    """Hexagonal Claim-Check routing port injected into MDM egress adapters."""

    @property
    def threshold_bytes(self) -> int: ...

    async def route(
        self,
        *,
        stream_name: str,
        payload_bytes: bytes,
        extension: str = "json",
        content_type: str = "application/json",
        batch_id: str | None = None,
        metadata: JsonDict | None = None,
        partition_date_utc: datetime | None = None,
    ) -> Result[ClaimCheckEnvelope, DomainError]: ...

    async def resolve_payload(self, envelope: ClaimCheckEnvelope) -> Result[bytes, DomainError]: ...


@dataclass(frozen=True)
class SftpUploadReceipt:
    """Receipt produced after an atomic remote SFTP upload (.tmp -> rename)."""

    remote_path: str
    bytes_written: int
    payload_sha256: str


class SftpTransferPort(Protocol):
    """Low-level async SFTP session operations injected into SftpOutboundClient."""

    async def write_bytes(self, remote_path: str, payload: bytes) -> None: ...

    async def rename(self, source_path: str, target_path: str) -> None: ...

    async def remove(self, remote_path: str) -> None: ...
