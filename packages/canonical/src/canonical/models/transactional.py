"""Pure transactional utility sync models: Inbound Audit, GEM, ServiceOrder, WorkOrder, DeliveryLedger."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta

from canonical.enums import (
    DeliverySourceRefType,
    DeliveryStatus,
    DeliveryTransport,
    GemEntityType,
    RawEventStatus,
    ServiceOrderStatus,
    ServiceOrderType,
    WorkOrderPriority,
    WorkOrderStatus,
)
from canonical.ids import IdPrefix
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    PayloadTooLargeError,
    Result,
    ValidationError,
    generate_id,
)

# Payloads <= 100 KiB are stored inline in PostgreSQL JSONB for <10ms Support inspection;
# larger payloads spill to Object Storage via bronze_uri / outbound_payload_uri.
INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES = 100 * 1024
DEFAULT_DELIVERY_LEASE_SECONDS = 300

ALLOWED_RAW_EVENT_TRANSITIONS: Mapping[RawEventStatus, frozenset[RawEventStatus]] = {
    RawEventStatus.RECEIVED: frozenset(
        {
            RawEventStatus.NORMALIZED,
            RawEventStatus.QUARANTINED,
            RawEventStatus.FAILED,
            RawEventStatus.REJECTED_UNMAPPED_ROUTE,
        }
    ),
    RawEventStatus.QUARANTINED: frozenset({RawEventStatus.NORMALIZED, RawEventStatus.FAILED}),
    RawEventStatus.FAILED: frozenset({RawEventStatus.NORMALIZED, RawEventStatus.QUARANTINED}),
    RawEventStatus.REJECTED_UNMAPPED_ROUTE: frozenset(),
    RawEventStatus.NORMALIZED: frozenset(),
}

ALLOWED_SERVICE_ORDER_TRANSITIONS: Mapping[ServiceOrderStatus, frozenset[ServiceOrderStatus]] = {
    ServiceOrderStatus.RECEIVED: frozenset(
        {
            ServiceOrderStatus.VALIDATED,
            ServiceOrderStatus.DISPATCHED,
            ServiceOrderStatus.COMPLETED,
            ServiceOrderStatus.FAILED,
            ServiceOrderStatus.CANCELLED,
        }
    ),
    ServiceOrderStatus.VALIDATED: frozenset(
        {
            ServiceOrderStatus.DISPATCHED,
            ServiceOrderStatus.COMPLETED,
            ServiceOrderStatus.FAILED,
            ServiceOrderStatus.CANCELLED,
        }
    ),
    ServiceOrderStatus.DISPATCHED: frozenset(
        {
            ServiceOrderStatus.COMPLETED,
            ServiceOrderStatus.FAILED,
            ServiceOrderStatus.CANCELLED,
        }
    ),
    ServiceOrderStatus.FAILED: frozenset(
        {
            ServiceOrderStatus.VALIDATED,
            ServiceOrderStatus.DISPATCHED,
            ServiceOrderStatus.COMPLETED,
            ServiceOrderStatus.CANCELLED,
        }
    ),
    ServiceOrderStatus.COMPLETED: frozenset(),
    ServiceOrderStatus.CANCELLED: frozenset(),
}
TERMINAL_SERVICE_ORDER_STATUSES: frozenset[ServiceOrderStatus] = frozenset(
    {ServiceOrderStatus.COMPLETED, ServiceOrderStatus.CANCELLED}
)

ALLOWED_WORK_ORDER_TRANSITIONS: Mapping[WorkOrderStatus, frozenset[WorkOrderStatus]] = {
    WorkOrderStatus.OPEN: frozenset(
        {
            WorkOrderStatus.ASSIGNED,
            WorkOrderStatus.IN_PROGRESS,
            WorkOrderStatus.COMPLETED,
            WorkOrderStatus.FAILED,
            WorkOrderStatus.CANCELLED,
        }
    ),
    WorkOrderStatus.ASSIGNED: frozenset(
        {
            WorkOrderStatus.IN_PROGRESS,
            WorkOrderStatus.COMPLETED,
            WorkOrderStatus.FAILED,
            WorkOrderStatus.CANCELLED,
        }
    ),
    WorkOrderStatus.IN_PROGRESS: frozenset(
        {
            WorkOrderStatus.COMPLETED,
            WorkOrderStatus.FAILED,
            WorkOrderStatus.CANCELLED,
        }
    ),
    WorkOrderStatus.FAILED: frozenset(
        {
            WorkOrderStatus.OPEN,
            WorkOrderStatus.ASSIGNED,
            WorkOrderStatus.IN_PROGRESS,
            WorkOrderStatus.COMPLETED,
            WorkOrderStatus.CANCELLED,
        }
    ),
    WorkOrderStatus.COMPLETED: frozenset(),
    WorkOrderStatus.CANCELLED: frozenset(),
}
TERMINAL_WORK_ORDER_STATUSES: frozenset[WorkOrderStatus] = frozenset(
    {WorkOrderStatus.COMPLETED, WorkOrderStatus.CANCELLED}
)


def _is_valid_sha256(value: str) -> bool:
    return len(value) == 64 and all(ch in "0123456789abcdef" for ch in value)


def _require_aware_utc(ts: datetime, field_name: str) -> DomainError | None:
    if ts.tzinfo is None or ts.utcoffset() is None:
        return ValidationError(
            code="NAIVE_TIMESTAMP",
            message=f"{field_name} must be timezone-aware UTC.",
            remediation_hint="Attach explicit UTC tzinfo before constructing canonical records.",
        )
    return None


def _validate_http_status_code(http_status_code: int | None) -> DomainError | None:
    if http_status_code is None:
        return None
    if isinstance(http_status_code, bool) or http_status_code < 100 or http_status_code > 599:
        return ValidationError(
            code="INVALID_HTTP_STATUS_CODE",
            message=f"http_status_code must be between 100 and 599 (got {http_status_code!r}).",
            remediation_hint="Record a valid RFC 9110 HTTP status code or leave None.",
        )
    return None


@dataclass(frozen=True)
class RawEventAudit:
    """Inbound transactional raw request/response audit record stored in PostgreSQL.

    Payloads <= 100 KiB live inline in ``request_payload_json`` / ``response_payload_json``;
    larger payloads MUST spill to ``bronze_uri`` in Object Storage.
    """

    id: str
    source_system: str
    event_type: str
    payload_sha256: str
    payload_bytes: int
    status: RawEventStatus
    received_at_utc: datetime
    external_dedup_key: str | None = None
    correlation_id: str | None = None
    http_status_code: int | None = None
    request_payload_json: JsonDict | None = None
    response_payload_json: JsonDict | None = None
    bronze_uri: str | None = None
    quarantine_reason_code: str | None = None
    processed_at_utc: datetime | None = None

    @classmethod
    def received(
        cls,
        *,
        source_system: str,
        event_type: str,
        payload_sha256: str,
        payload_bytes: int,
        received_at_utc: datetime,
        external_dedup_key: str | None = None,
        correlation_id: str | None = None,
        http_status_code: int | None = None,
        request_payload_json: JsonDict | None = None,
        response_payload_json: JsonDict | None = None,
        bronze_uri: str | None = None,
        event_id: str | None = None,
    ) -> Result[RawEventAudit, DomainError]:
        src = source_system.strip()
        evt = event_type.strip()
        if not src or not evt:
            return Result.fail(
                ValidationError(
                    code="INVALID_RAW_EVENT_METADATA",
                    message="source_system and event_type must be non-empty.",
                    remediation_hint="Provide non-blank source_system and event_type.",
                )
            )
        digest = payload_sha256.strip().lower()
        if not _is_valid_sha256(digest):
            return Result.fail(
                ValidationError(
                    code="INVALID_PAYLOAD_SHA256",
                    message="payload_sha256 must be a 64-character lowercase hex SHA-256 digest.",
                    remediation_hint="Compute SHA-256 over the raw inbound payload bytes.",
                )
            )
        if isinstance(payload_bytes, bool) or payload_bytes < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_PAYLOAD_BYTES",
                    message="payload_bytes cannot be negative.",
                    remediation_hint="Measure raw payload byte length before persistence.",
                )
            )
        ts_err = _require_aware_utc(received_at_utc, "received_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        http_err = _validate_http_status_code(http_status_code)
        if http_err is not None:
            return Result.fail(http_err)
        cleaned_uri = bronze_uri.strip() if bronze_uri is not None else None
        if cleaned_uri == "":
            cleaned_uri = None
        if (
            payload_bytes > INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES
            and request_payload_json is not None
        ):
            return Result.fail(
                PayloadTooLargeError(
                    code="INLINE_PAYLOAD_TOO_LARGE",
                    message=(
                        f"payload_bytes ({payload_bytes}) exceeds inline JSONB limit "
                        f"({INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES} bytes)."
                    ),
                    remediation_hint="Spill payloads >100 KiB to Object Storage and pass bronze_uri instead of request_payload_json.",
                )
            )
        if request_payload_json is None and cleaned_uri is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_RAW_PAYLOAD_REFERENCE",
                    message="RawEventAudit requires either request_payload_json or bronze_uri.",
                    remediation_hint="Store <=100 KiB payloads inline in JSONB or spill larger payloads to bronze_uri.",
                )
            )
        cleaned_dedup = (
            external_dedup_key.strip()
            if external_dedup_key and external_dedup_key.strip()
            else None
        )
        return Result.ok(
            cls(
                id=event_id or generate_id(IdPrefix.RAW_EVENT_AUDIT),
                source_system=src,
                event_type=evt,
                payload_sha256=digest,
                payload_bytes=payload_bytes,
                status=RawEventStatus.RECEIVED,
                received_at_utc=received_at_utc.astimezone(UTC),
                external_dedup_key=cleaned_dedup,
                correlation_id=(
                    correlation_id.strip() if correlation_id and correlation_id.strip() else None
                ),
                http_status_code=http_status_code,
                request_payload_json=(
                    dict(request_payload_json) if request_payload_json is not None else None
                ),
                response_payload_json=(
                    dict(response_payload_json) if response_payload_json is not None else None
                ),
                bronze_uri=cleaned_uri,
            )
        )

    def can_transition_to(self, target: RawEventStatus) -> bool:
        return target in ALLOWED_RAW_EVENT_TRANSITIONS[self.status]

    def _validate_transition(
        self,
        *,
        target: RawEventStatus,
        processed_at_utc: datetime,
        http_status_code: int | None,
    ) -> DomainError | None:
        if not self.can_transition_to(target):
            return ConflictError(
                code="INVALID_RAW_EVENT_TRANSITION",
                message=(
                    f"Cannot transition RawEventAudit '{self.id}' from "
                    f"{self.status.value} to {target.value}."
                ),
                remediation_hint=(
                    "Only RECEIVED/QUARANTINED/FAILED events may advance; "
                    "NORMALIZED and REJECTED_UNMAPPED_ROUTE are terminal."
                ),
            )
        ts_err = _require_aware_utc(processed_at_utc, "processed_at_utc")
        if ts_err is not None:
            return ts_err
        if processed_at_utc.astimezone(UTC) < self.received_at_utc:
            return ValidationError(
                code="INVALID_TIMESTAMP_ORDER",
                message="processed_at_utc cannot precede received_at_utc.",
                remediation_hint="Use monotonic UTC clock timestamps when processing inbound events.",
            )
        return _validate_http_status_code(http_status_code)

    def mark_normalized(
        self,
        *,
        processed_at_utc: datetime,
        http_status_code: int | None = None,
        response_payload_json: JsonDict | None = None,
    ) -> Result[RawEventAudit, DomainError]:
        err = self._validate_transition(
            target=RawEventStatus.NORMALIZED,
            processed_at_utc=processed_at_utc,
            http_status_code=http_status_code,
        )
        if err is not None:
            return Result.fail(err)
        return Result.ok(
            replace(
                self,
                status=RawEventStatus.NORMALIZED,
                quarantine_reason_code=None,
                processed_at_utc=processed_at_utc.astimezone(UTC),
                http_status_code=(
                    http_status_code if http_status_code is not None else self.http_status_code
                ),
                response_payload_json=(
                    dict(response_payload_json)
                    if response_payload_json is not None
                    else self.response_payload_json
                ),
            )
        )

    def mark_quarantined(
        self,
        *,
        reason_code: str,
        processed_at_utc: datetime,
        http_status_code: int | None = None,
        response_payload_json: JsonDict | None = None,
    ) -> Result[RawEventAudit, DomainError]:
        cleaned_reason = reason_code.strip()
        if not cleaned_reason:
            return Result.fail(
                ValidationError(
                    code="INVALID_QUARANTINE_REASON",
                    message="reason_code must be non-empty when quarantining a raw event.",
                    remediation_hint="Provide a QuarantineReasonCode string.",
                )
            )
        err = self._validate_transition(
            target=RawEventStatus.QUARANTINED,
            processed_at_utc=processed_at_utc,
            http_status_code=http_status_code,
        )
        if err is not None:
            return Result.fail(err)
        return Result.ok(
            replace(
                self,
                status=RawEventStatus.QUARANTINED,
                quarantine_reason_code=cleaned_reason,
                processed_at_utc=processed_at_utc.astimezone(UTC),
                http_status_code=(
                    http_status_code if http_status_code is not None else self.http_status_code
                ),
                response_payload_json=(
                    dict(response_payload_json)
                    if response_payload_json is not None
                    else self.response_payload_json
                ),
            )
        )

    def mark_failed(
        self,
        *,
        error_code: str,
        processed_at_utc: datetime,
        http_status_code: int | None = None,
        response_payload_json: JsonDict | None = None,
    ) -> Result[RawEventAudit, DomainError]:
        cleaned_code = error_code.strip()
        if not cleaned_code:
            return Result.fail(
                ValidationError(
                    code="INVALID_FAILURE_REASON",
                    message="error_code must be non-empty when marking a raw event FAILED.",
                    remediation_hint="Provide a structured error code for operational triage.",
                )
            )
        err = self._validate_transition(
            target=RawEventStatus.FAILED,
            processed_at_utc=processed_at_utc,
            http_status_code=http_status_code,
        )
        if err is not None:
            return Result.fail(err)
        return Result.ok(
            replace(
                self,
                status=RawEventStatus.FAILED,
                quarantine_reason_code=cleaned_code,
                processed_at_utc=processed_at_utc.astimezone(UTC),
                http_status_code=(
                    http_status_code if http_status_code is not None else self.http_status_code
                ),
                response_payload_json=(
                    dict(response_payload_json)
                    if response_payload_json is not None
                    else self.response_payload_json
                ),
            )
        )

    def mark_rejected_unmapped_route(
        self,
        *,
        processed_at_utc: datetime,
        http_status_code: int = 404,
        response_payload_json: JsonDict | None = None,
    ) -> Result[RawEventAudit, DomainError]:
        err = self._validate_transition(
            target=RawEventStatus.REJECTED_UNMAPPED_ROUTE,
            processed_at_utc=processed_at_utc,
            http_status_code=http_status_code,
        )
        if err is not None:
            return Result.fail(err)
        return Result.ok(
            replace(
                self,
                status=RawEventStatus.REJECTED_UNMAPPED_ROUTE,
                quarantine_reason_code="WEBHOOK_ROUTE_NOT_CONFIGURED",
                processed_at_utc=processed_at_utc.astimezone(UTC),
                http_status_code=http_status_code,
                response_payload_json=(
                    dict(response_payload_json)
                    if response_payload_json is not None
                    else self.response_payload_json
                ),
            )
        )


@dataclass(frozen=True)
class GlobalEntityMapEntry:
    """Global Entity Map (GEM) crosswalk entry linking 1 canonical entity to N external system IDs."""

    id: str
    entity_type: GemEntityType
    canonical_id: str
    external_system: str
    external_id: str
    created_at_utc: datetime
    updated_at_utc: datetime
    last_synced_hash: str | None = None
    last_synced_at_utc: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        entity_type: GemEntityType,
        canonical_id: str,
        external_system: str,
        external_id: str,
        now_utc: datetime,
        last_synced_hash: str | None = None,
        last_synced_at_utc: datetime | None = None,
        entry_id: str | None = None,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        c_id = canonical_id.strip()
        ext_sys = external_system.strip().lower()
        ext_id = external_id.strip()
        if not c_id or not ext_sys or not ext_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_GEM_MAPPING",
                    message="canonical_id, external_system, and external_id must be non-empty.",
                    remediation_hint="Provide valid identifiers for GEM crosswalk registration.",
                )
            )
        ts_err = _require_aware_utc(now_utc, "now_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        cleaned_hash: str | None = None
        if last_synced_hash is not None:
            cleaned_hash = last_synced_hash.strip().lower()
            if not _is_valid_sha256(cleaned_hash):
                return Result.fail(
                    ValidationError(
                        code="INVALID_SYNC_HASH",
                        message="last_synced_hash must be a 64-character lowercase hex SHA-256 digest.",
                        remediation_hint="Compute SHA-256 over the canonical outbound projection.",
                    )
                )
        if last_synced_at_utc is not None:
            sync_err = _require_aware_utc(last_synced_at_utc, "last_synced_at_utc")
            if sync_err is not None:
                return Result.fail(sync_err)
        utc_now = now_utc.astimezone(UTC)
        return Result.ok(
            cls(
                id=entry_id or generate_id(IdPrefix.GLOBAL_ENTITY_MAP),
                entity_type=entity_type,
                canonical_id=c_id,
                external_system=ext_sys,
                external_id=ext_id,
                created_at_utc=utc_now,
                updated_at_utc=utc_now,
                last_synced_hash=cleaned_hash,
                last_synced_at_utc=(
                    last_synced_at_utc.astimezone(UTC) if last_synced_at_utc is not None else None
                ),
            )
        )

    def with_sync_state(
        self,
        *,
        synced_hash: str,
        synced_at_utc: datetime,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        digest = synced_hash.strip().lower()
        if not _is_valid_sha256(digest):
            return Result.fail(
                ValidationError(
                    code="INVALID_SYNC_HASH",
                    message="synced_hash must be a 64-character lowercase hex SHA-256 digest.",
                    remediation_hint="Pass a valid SHA-256 hex digest.",
                )
            )
        ts_err = _require_aware_utc(synced_at_utc, "synced_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_ts = synced_at_utc.astimezone(UTC)
        if utc_ts < self.updated_at_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP_ORDER",
                    message="synced_at_utc cannot precede GlobalEntityMapEntry.updated_at_utc.",
                    remediation_hint="Pass a monotonic UTC timestamp when recording sync state.",
                )
            )
        return Result.ok(
            replace(
                self,
                last_synced_hash=digest,
                last_synced_at_utc=utc_ts,
                updated_at_utc=utc_ts,
            )
        )

    def with_reassigned_external_id(
        self,
        *,
        new_external_id: str,
        updated_at_utc: datetime,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        cleaned = new_external_id.strip()
        if not cleaned:
            return Result.fail(
                ValidationError(
                    code="INVALID_GEM_MAPPING",
                    message="new_external_id must be non-empty.",
                    remediation_hint="Provide a non-blank replacement external identifier.",
                )
            )
        ts_err = _require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_upd = updated_at_utc.astimezone(UTC)
        if utc_upd < self.updated_at_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP_ORDER",
                    message="updated_at_utc cannot precede GlobalEntityMapEntry.updated_at_utc.",
                    remediation_hint="Pass a monotonic UTC timestamp when reassigning GEM.",
                )
            )
        id_changed = cleaned != self.external_id
        return Result.ok(
            replace(
                self,
                external_id=cleaned,
                last_synced_hash=None if id_changed else self.last_synced_hash,
                last_synced_at_utc=None if id_changed else self.last_synced_at_utc,
                updated_at_utc=utc_upd,
            )
        )


@dataclass(frozen=True)
class ServiceOrder:
    """Authoritative canonical CIS service order (Move-In, Move-Out, Meter Swap, Connect/Disconnect)."""

    id: str
    external_order_id: str
    service_point_id: str
    order_type: ServiceOrderType
    status: ServiceOrderStatus
    requested_at_utc: datetime
    updated_at_utc: datetime
    meter_serial: str | None = None
    premise_id: str | None = None
    scheduled_at_utc: datetime | None = None
    completed_at_utc: datetime | None = None
    correlation_id: str | None = None
    source_event_id: str | None = None
    source_connection_id: str | None = None
    payload: JsonDict = field(default_factory=dict)

    @classmethod
    def create(
        cls,
        *,
        external_order_id: str,
        service_point_id: str,
        order_type: ServiceOrderType,
        requested_at_utc: datetime,
        status: ServiceOrderStatus = ServiceOrderStatus.RECEIVED,
        updated_at_utc: datetime | None = None,
        meter_serial: str | None = None,
        premise_id: str | None = None,
        scheduled_at_utc: datetime | None = None,
        completed_at_utc: datetime | None = None,
        correlation_id: str | None = None,
        source_event_id: str | None = None,
        source_connection_id: str | None = None,
        payload: JsonDict | None = None,
        service_order_id: str | None = None,
    ) -> Result[ServiceOrder, DomainError]:
        ext_id = external_order_id.strip()
        sp_id = service_point_id.strip()
        if not ext_id or not sp_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_SERVICE_ORDER",
                    message="external_order_id and service_point_id must be non-empty.",
                    remediation_hint="Provide non-blank external_order_id and service_point_id.",
                )
            )
        ts_err = _require_aware_utc(requested_at_utc, "requested_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_req = requested_at_utc.astimezone(UTC)

        if scheduled_at_utc is not None:
            sched_err = _require_aware_utc(scheduled_at_utc, "scheduled_at_utc")
            if sched_err is not None:
                return Result.fail(sched_err)

        utc_comp: datetime | None = None
        if completed_at_utc is not None:
            comp_err = _require_aware_utc(completed_at_utc, "completed_at_utc")
            if comp_err is not None:
                return Result.fail(comp_err)
            utc_comp = completed_at_utc.astimezone(UTC)
            if utc_comp < utc_req:
                return Result.fail(
                    ValidationError(
                        code="INVALID_TIMESTAMP_ORDER",
                        message="completed_at_utc cannot precede requested_at_utc.",
                        remediation_hint="Ensure completion timestamp is >= requested_at_utc.",
                    )
                )

        if status is ServiceOrderStatus.COMPLETED and utc_comp is None:
            return Result.fail(
                ValidationError(
                    code="INVALID_SERVICE_ORDER_COMPLETION_STATE",
                    message="ServiceOrder with status COMPLETED requires completed_at_utc.",
                    remediation_hint="Pass completed_at_utc when constructing a COMPLETED ServiceOrder.",
                )
            )
        if status is not ServiceOrderStatus.COMPLETED and utc_comp is not None:
            return Result.fail(
                ValidationError(
                    code="INVALID_SERVICE_ORDER_COMPLETION_STATE",
                    message=(
                        f"ServiceOrder with non-COMPLETED status '{status.value}' cannot set completed_at_utc."
                    ),
                    remediation_hint="Omit completed_at_utc until the ServiceOrder reaches COMPLETED.",
                )
            )

        utc_upd = utc_comp if utc_comp is not None else utc_req
        if updated_at_utc is not None:
            upd_err = _require_aware_utc(updated_at_utc, "updated_at_utc")
            if upd_err is not None:
                return Result.fail(upd_err)
            utc_upd = updated_at_utc.astimezone(UTC)
            if utc_upd < utc_req or (utc_comp is not None and utc_upd < utc_comp):
                return Result.fail(
                    ValidationError(
                        code="INVALID_TIMESTAMP_ORDER",
                        message="updated_at_utc cannot precede requested_at_utc or completed_at_utc.",
                        remediation_hint="Provide monotonic UTC timestamps on ServiceOrder.",
                    )
                )

        return Result.ok(
            cls(
                id=service_order_id or generate_id(IdPrefix.SERVICE_ORDER),
                external_order_id=ext_id,
                service_point_id=sp_id,
                order_type=order_type,
                status=status,
                requested_at_utc=utc_req,
                updated_at_utc=utc_upd,
                meter_serial=(
                    meter_serial.strip() if meter_serial and meter_serial.strip() else None
                ),
                premise_id=premise_id.strip() if premise_id and premise_id.strip() else None,
                scheduled_at_utc=(
                    scheduled_at_utc.astimezone(UTC) if scheduled_at_utc is not None else None
                ),
                completed_at_utc=utc_comp,
                correlation_id=(
                    correlation_id.strip() if correlation_id and correlation_id.strip() else None
                ),
                source_event_id=(
                    source_event_id.strip() if source_event_id and source_event_id.strip() else None
                ),
                source_connection_id=(
                    source_connection_id.strip()
                    if source_connection_id and source_connection_id.strip()
                    else None
                ),
                payload=dict(payload or {}),
            )
        )

    def can_transition_to(self, target: ServiceOrderStatus) -> bool:
        return target in ALLOWED_SERVICE_ORDER_TRANSITIONS[self.status]

    def _transition(
        self,
        *,
        target: ServiceOrderStatus,
        updated_at_utc: datetime,
        completed_at_utc: datetime | None = None,
    ) -> Result[ServiceOrder, DomainError]:
        if not self.can_transition_to(target):
            return Result.fail(
                ConflictError(
                    code="INVALID_SERVICE_ORDER_TRANSITION",
                    message=(
                        f"Cannot transition ServiceOrder '{self.id}' from "
                        f"{self.status.value} to {target.value}."
                    ),
                    remediation_hint="Respect the ServiceOrder lifecycle state machine; terminal states cannot regress.",
                )
            )
        ts_err = _require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_upd = updated_at_utc.astimezone(UTC)
        if utc_upd < self.updated_at_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP_ORDER",
                    message="updated_at_utc cannot precede current ServiceOrder.updated_at_utc.",
                    remediation_hint="Ignore stale out-of-order updates or pass a newer UTC timestamp.",
                )
            )
        return Result.ok(
            replace(
                self,
                status=target,
                updated_at_utc=utc_upd,
                completed_at_utc=completed_at_utc,
            )
        )

    def mark_validated(self, *, updated_at_utc: datetime) -> Result[ServiceOrder, DomainError]:
        return self._transition(target=ServiceOrderStatus.VALIDATED, updated_at_utc=updated_at_utc)

    def mark_dispatched(self, *, updated_at_utc: datetime) -> Result[ServiceOrder, DomainError]:
        return self._transition(target=ServiceOrderStatus.DISPATCHED, updated_at_utc=updated_at_utc)

    def mark_completed(self, *, completed_at_utc: datetime) -> Result[ServiceOrder, DomainError]:
        ts_err = _require_aware_utc(completed_at_utc, "completed_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_comp = completed_at_utc.astimezone(UTC)
        return self._transition(
            target=ServiceOrderStatus.COMPLETED,
            updated_at_utc=utc_comp,
            completed_at_utc=utc_comp,
        )

    def mark_failed(self, *, updated_at_utc: datetime) -> Result[ServiceOrder, DomainError]:
        return self._transition(target=ServiceOrderStatus.FAILED, updated_at_utc=updated_at_utc)

    def mark_cancelled(self, *, updated_at_utc: datetime) -> Result[ServiceOrder, DomainError]:
        return self._transition(target=ServiceOrderStatus.CANCELLED, updated_at_utc=updated_at_utc)


@dataclass(frozen=True)
class WorkOrder:
    """Authoritative canonical field service work order (CIS/ERP <-> IBM Maximo / SAP PM)."""

    id: str
    external_work_order_id: str
    service_point_id: str
    work_type: str
    status: WorkOrderStatus
    priority: WorkOrderPriority
    created_at_utc: datetime
    updated_at_utc: datetime
    meter_serial: str | None = None
    premise_id: str | None = None
    assigned_crew: str | None = None
    correlation_id: str | None = None
    source_event_id: str | None = None
    source_connection_id: str | None = None
    completed_at_utc: datetime | None = None
    payload: JsonDict = field(default_factory=dict)

    @classmethod
    def create(
        cls,
        *,
        external_work_order_id: str,
        service_point_id: str,
        work_type: str,
        created_at_utc: datetime,
        status: WorkOrderStatus = WorkOrderStatus.OPEN,
        priority: WorkOrderPriority | int = WorkOrderPriority.NORMAL,
        updated_at_utc: datetime | None = None,
        meter_serial: str | None = None,
        premise_id: str | None = None,
        assigned_crew: str | None = None,
        correlation_id: str | None = None,
        source_event_id: str | None = None,
        source_connection_id: str | None = None,
        completed_at_utc: datetime | None = None,
        payload: JsonDict | None = None,
        work_order_id: str | None = None,
    ) -> Result[WorkOrder, DomainError]:
        ext_id = external_work_order_id.strip()
        sp_id = service_point_id.strip()
        w_type = work_type.strip()
        if not ext_id or not sp_id or not w_type:
            return Result.fail(
                ValidationError(
                    code="INVALID_WORK_ORDER",
                    message="external_work_order_id, service_point_id, and work_type must be non-empty.",
                    remediation_hint="Provide non-blank identifiers and work_type.",
                )
            )
        if isinstance(priority, bool):
            return Result.fail(
                ValidationError(
                    code="INVALID_WORK_ORDER_PRIORITY",
                    message=f"WorkOrder priority must be 1..5 (got bool {priority!r}).",
                    remediation_hint="Use WorkOrderPriority (1=EMERGENCY .. 5=ROUTINE).",
                )
            )
        try:
            typed_priority = WorkOrderPriority(priority)
        except ValueError:
            return Result.fail(
                ValidationError(
                    code="INVALID_WORK_ORDER_PRIORITY",
                    message=f"WorkOrder priority must be between 1 and 5 (got {priority}).",
                    remediation_hint="Map vendor urgency to WorkOrderPriority (1=EMERGENCY .. 5=ROUTINE).",
                )
            )
        ts_err = _require_aware_utc(created_at_utc, "created_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_created = created_at_utc.astimezone(UTC)

        utc_comp: datetime | None = None
        if completed_at_utc is not None:
            comp_err = _require_aware_utc(completed_at_utc, "completed_at_utc")
            if comp_err is not None:
                return Result.fail(comp_err)
            utc_comp = completed_at_utc.astimezone(UTC)
            if utc_comp < utc_created:
                return Result.fail(
                    ValidationError(
                        code="INVALID_TIMESTAMP_ORDER",
                        message="completed_at_utc cannot precede created_at_utc.",
                        remediation_hint="Ensure completion timestamp is >= created_at_utc.",
                    )
                )

        if status is WorkOrderStatus.COMPLETED and utc_comp is None:
            return Result.fail(
                ValidationError(
                    code="INVALID_WORK_ORDER_COMPLETION_STATE",
                    message="WorkOrder with status COMPLETED requires completed_at_utc.",
                    remediation_hint="Pass completed_at_utc when constructing a COMPLETED WorkOrder.",
                )
            )
        if status is not WorkOrderStatus.COMPLETED and utc_comp is not None:
            return Result.fail(
                ValidationError(
                    code="INVALID_WORK_ORDER_COMPLETION_STATE",
                    message=(
                        f"WorkOrder with non-COMPLETED status '{status.value}' cannot set completed_at_utc."
                    ),
                    remediation_hint="Omit completed_at_utc until the WorkOrder reaches COMPLETED.",
                )
            )

        utc_upd = utc_comp if utc_comp is not None else utc_created
        if updated_at_utc is not None:
            upd_err = _require_aware_utc(updated_at_utc, "updated_at_utc")
            if upd_err is not None:
                return Result.fail(upd_err)
            utc_upd = updated_at_utc.astimezone(UTC)
            if utc_upd < utc_created or (utc_comp is not None and utc_upd < utc_comp):
                return Result.fail(
                    ValidationError(
                        code="INVALID_TIMESTAMP_ORDER",
                        message="updated_at_utc cannot precede created_at_utc or completed_at_utc.",
                        remediation_hint="Provide monotonic UTC timestamps on WorkOrder.",
                    )
                )

        return Result.ok(
            cls(
                id=work_order_id or generate_id(IdPrefix.WORK_ORDER),
                external_work_order_id=ext_id,
                service_point_id=sp_id,
                work_type=w_type,
                status=status,
                priority=typed_priority,
                created_at_utc=utc_created,
                updated_at_utc=utc_upd,
                meter_serial=(
                    meter_serial.strip() if meter_serial and meter_serial.strip() else None
                ),
                premise_id=premise_id.strip() if premise_id and premise_id.strip() else None,
                assigned_crew=(
                    assigned_crew.strip() if assigned_crew and assigned_crew.strip() else None
                ),
                correlation_id=(
                    correlation_id.strip() if correlation_id and correlation_id.strip() else None
                ),
                source_event_id=(
                    source_event_id.strip() if source_event_id and source_event_id.strip() else None
                ),
                source_connection_id=(
                    source_connection_id.strip()
                    if source_connection_id and source_connection_id.strip()
                    else None
                ),
                completed_at_utc=utc_comp,
                payload=dict(payload or {}),
            )
        )

    def can_transition_to(self, target: WorkOrderStatus) -> bool:
        return target in ALLOWED_WORK_ORDER_TRANSITIONS[self.status]

    def _transition(
        self,
        *,
        target: WorkOrderStatus,
        updated_at_utc: datetime,
        assigned_crew: str | None = None,
        completed_at_utc: datetime | None = None,
    ) -> Result[WorkOrder, DomainError]:
        if not self.can_transition_to(target):
            return Result.fail(
                ConflictError(
                    code="INVALID_WORK_ORDER_TRANSITION",
                    message=(
                        f"Cannot transition WorkOrder '{self.id}' from "
                        f"{self.status.value} to {target.value}."
                    ),
                    remediation_hint="Respect the WorkOrder lifecycle state machine; terminal states cannot regress.",
                )
            )
        ts_err = _require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_upd = updated_at_utc.astimezone(UTC)
        if utc_upd < self.updated_at_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP_ORDER",
                    message="updated_at_utc cannot precede current WorkOrder.updated_at_utc.",
                    remediation_hint="Ignore stale out-of-order updates or pass a newer UTC timestamp.",
                )
            )
        return Result.ok(
            replace(
                self,
                status=target,
                updated_at_utc=utc_upd,
                assigned_crew=assigned_crew if assigned_crew is not None else self.assigned_crew,
                completed_at_utc=completed_at_utc,
            )
        )

    def assign_crew(
        self, *, assigned_crew: str, updated_at_utc: datetime
    ) -> Result[WorkOrder, DomainError]:
        cleaned_crew = assigned_crew.strip()
        if not cleaned_crew:
            return Result.fail(
                ValidationError(
                    code="INVALID_CREW_ASSIGNMENT",
                    message="assigned_crew must be non-empty.",
                    remediation_hint="Provide a non-blank crew identifier when assigning a WorkOrder.",
                )
            )
        return self._transition(
            target=WorkOrderStatus.ASSIGNED,
            updated_at_utc=updated_at_utc,
            assigned_crew=cleaned_crew,
        )

    def mark_in_progress(self, *, updated_at_utc: datetime) -> Result[WorkOrder, DomainError]:
        return self._transition(target=WorkOrderStatus.IN_PROGRESS, updated_at_utc=updated_at_utc)

    def mark_completed(self, *, completed_at_utc: datetime) -> Result[WorkOrder, DomainError]:
        ts_err = _require_aware_utc(completed_at_utc, "completed_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_comp = completed_at_utc.astimezone(UTC)
        return self._transition(
            target=WorkOrderStatus.COMPLETED,
            updated_at_utc=utc_comp,
            completed_at_utc=utc_comp,
        )

    def mark_failed(self, *, updated_at_utc: datetime) -> Result[WorkOrder, DomainError]:
        return self._transition(target=WorkOrderStatus.FAILED, updated_at_utc=updated_at_utc)

    def mark_cancelled(self, *, updated_at_utc: datetime) -> Result[WorkOrder, DomainError]:
        return self._transition(target=WorkOrderStatus.CANCELLED, updated_at_utc=updated_at_utc)


@dataclass(frozen=True)
class DeliveryLedgerEntry:
    """Two-Phase Outbound Delivery Ledger entry ensuring zero duplicate external side effects.

    Tracks lease expiry (``lease_expires_at_utc``) and attempt counts (``attempt_count``)
    to prevent permanent ``IN_FLIGHT`` deadlocks on worker crash while safely flagging
    uncertain side effects for reconciliation.
    """

    id: str
    idempotency_key: str
    target_system: str
    transport: DeliveryTransport
    source_ref_type: DeliverySourceRefType
    source_ref_id: str
    status: DeliveryStatus
    payload_sha256: str
    record_count: int
    created_at_utc: datetime
    updated_at_utc: datetime
    attempt_count: int = 1
    lease_expires_at_utc: datetime | None = None
    correlation_id: str | None = None
    http_status_code: int | None = None
    external_ack_id: str | None = None
    request_payload_json: JsonDict | None = None
    response_payload_json: JsonDict | None = None
    outbound_payload_uri: str | None = None
    error_code: str | None = None
    error_detail: str | None = None
    delivered_at_utc: datetime | None = None

    @classmethod
    def in_flight(
        cls,
        *,
        idempotency_key: str,
        target_system: str,
        transport: DeliveryTransport,
        source_ref_type: DeliverySourceRefType,
        source_ref_id: str,
        payload_sha256: str,
        record_count: int,
        created_at_utc: datetime,
        lease_seconds: int = DEFAULT_DELIVERY_LEASE_SECONDS,
        attempt_count: int = 1,
        correlation_id: str | None = None,
        request_payload_json: JsonDict | None = None,
        outbound_payload_uri: str | None = None,
        entry_id: str | None = None,
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        idem = idempotency_key.strip()
        tgt = target_system.strip().lower()
        ref = source_ref_id.strip()
        if not idem or not tgt or not ref:
            return Result.fail(
                ValidationError(
                    code="INVALID_DELIVERY_LEDGER_ENTRY",
                    message="idempotency_key, target_system, and source_ref_id must be non-empty.",
                    remediation_hint="Construct a deterministic idempotency_key before Phase 1 claim.",
                )
            )
        digest = payload_sha256.strip().lower()
        if not _is_valid_sha256(digest):
            return Result.fail(
                ValidationError(
                    code="INVALID_PAYLOAD_SHA256",
                    message="payload_sha256 must be a 64-character lowercase hex SHA-256 digest.",
                    remediation_hint="Hash the serialized outbound wire payload before Phase 1 claim.",
                )
            )
        if isinstance(record_count, bool) or record_count < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_RECORD_COUNT",
                    message="record_count cannot be negative.",
                    remediation_hint="Set record_count to the exact number of records in the payload.",
                )
            )
        if isinstance(attempt_count, bool) or attempt_count < 1:
            return Result.fail(
                ValidationError(
                    code="INVALID_ATTEMPT_COUNT",
                    message="attempt_count must be >= 1.",
                    remediation_hint="Start attempt_count at 1 and increment on each reclaim.",
                )
            )
        if isinstance(lease_seconds, bool) or lease_seconds <= 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_LEASE_DURATION",
                    message="lease_seconds must be positive.",
                    remediation_hint="Configure a positive IN_FLIGHT lease window (default 300s).",
                )
            )
        ts_err = _require_aware_utc(created_at_utc, "created_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        cleaned_uri = (
            outbound_payload_uri.strip()
            if outbound_payload_uri and outbound_payload_uri.strip()
            else None
        )
        if request_payload_json is None and cleaned_uri is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_DELIVERY_PAYLOAD_REFERENCE",
                    message="DeliveryLedgerEntry requires request_payload_json or outbound_payload_uri.",
                    remediation_hint="Store <=100 KiB scrubbed payload inline or pre-allocate an audit outbound_payload_uri.",
                )
            )
        utc_created = created_at_utc.astimezone(UTC)
        return Result.ok(
            cls(
                id=entry_id or generate_id(IdPrefix.DELIVERY_LEDGER),
                idempotency_key=idem,
                target_system=tgt,
                transport=transport,
                source_ref_type=source_ref_type,
                source_ref_id=ref,
                status=DeliveryStatus.IN_FLIGHT,
                payload_sha256=digest,
                record_count=record_count,
                created_at_utc=utc_created,
                updated_at_utc=utc_created,
                attempt_count=attempt_count,
                lease_expires_at_utc=utc_created + timedelta(seconds=lease_seconds),
                correlation_id=(
                    correlation_id.strip() if correlation_id and correlation_id.strip() else None
                ),
                request_payload_json=(
                    dict(request_payload_json) if request_payload_json is not None else None
                ),
                outbound_payload_uri=cleaned_uri,
            )
        )

    def is_lease_expired(self, *, now_utc: datetime) -> bool:
        if now_utc.tzinfo is None or now_utc.utcoffset() is None:
            raise ValueError("now_utc must be timezone-aware UTC.")
        if self.status is not DeliveryStatus.IN_FLIGHT:
            return False
        if self.lease_expires_at_utc is None:
            return True
        return now_utc.astimezone(UTC) >= self.lease_expires_at_utc

    def reclaim_in_flight(
        self,
        *,
        claimed_at_utc: datetime,
        lease_seconds: int = DEFAULT_DELIVERY_LEASE_SECONDS,
        request_payload_json: JsonDict | None = None,
        outbound_payload_uri: str | None = None,
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        if self.status not in (DeliveryStatus.FAILED, DeliveryStatus.RETRYING):
            return Result.fail(
                ConflictError(
                    code="INVALID_DELIVERY_RECLAIM",
                    message=(
                        f"Cannot reclaim delivery '{self.id}' from status '{self.status.value}'."
                    ),
                    remediation_hint="Only FAILED or RETRYING ledger rows may be automatically reclaimed.",
                )
            )
        ts_err = _require_aware_utc(claimed_at_utc, "claimed_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        if isinstance(lease_seconds, bool) or lease_seconds <= 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_LEASE_DURATION",
                    message="lease_seconds must be positive.",
                    remediation_hint="Pass a positive IN_FLIGHT lease window.",
                )
            )
        utc_now = claimed_at_utc.astimezone(UTC)
        if utc_now < self.updated_at_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP_ORDER",
                    message="claimed_at_utc cannot precede current DeliveryLedgerEntry.updated_at_utc.",
                    remediation_hint="Use monotonic UTC timestamps when reclaiming a delivery.",
                )
            )
        cleaned_uri = (
            outbound_payload_uri.strip()
            if outbound_payload_uri and outbound_payload_uri.strip()
            else self.outbound_payload_uri
        )
        return Result.ok(
            replace(
                self,
                status=DeliveryStatus.IN_FLIGHT,
                attempt_count=self.attempt_count + 1,
                updated_at_utc=utc_now,
                lease_expires_at_utc=utc_now + timedelta(seconds=lease_seconds),
                http_status_code=None,
                external_ack_id=None,
                request_payload_json=(
                    dict(request_payload_json)
                    if request_payload_json is not None
                    else self.request_payload_json
                ),
                response_payload_json=None,
                outbound_payload_uri=cleaned_uri,
                error_code=None,
                error_detail=None,
                delivered_at_utc=None,
            )
        )

    def mark_delivered(
        self,
        *,
        delivered_at_utc: datetime,
        external_ack_id: str | None = None,
        http_status_code: int | None = None,
        response_payload_json: JsonDict | None = None,
        outbound_payload_uri: str | None = None,
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        if self.status is not DeliveryStatus.IN_FLIGHT:
            return Result.fail(
                ConflictError(
                    code="DELIVERY_ALREADY_FINALIZED"
                    if self.status is DeliveryStatus.DELIVERED
                    else "INVALID_DELIVERY_TRANSITION",
                    message=(
                        f"Cannot mark delivery '{self.id}' DELIVERED from status '{self.status.value}'."
                    ),
                    remediation_hint="Only an active IN_FLIGHT delivery can transition to DELIVERED.",
                )
            )
        ts_err = _require_aware_utc(delivered_at_utc, "delivered_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_deliv = delivered_at_utc.astimezone(UTC)
        if utc_deliv < self.created_at_utc or utc_deliv < self.updated_at_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP_ORDER",
                    message="delivered_at_utc cannot precede created_at_utc or updated_at_utc.",
                    remediation_hint="Use monotonic UTC clock timestamps when finalizing delivery.",
                )
            )
        http_err = _validate_http_status_code(http_status_code)
        if http_err is not None:
            return Result.fail(http_err)
        return Result.ok(
            replace(
                self,
                status=DeliveryStatus.DELIVERED,
                updated_at_utc=utc_deliv,
                delivered_at_utc=utc_deliv,
                lease_expires_at_utc=None,
                external_ack_id=(
                    external_ack_id.strip()
                    if external_ack_id and external_ack_id.strip()
                    else self.external_ack_id
                ),
                http_status_code=(
                    http_status_code if http_status_code is not None else self.http_status_code
                ),
                response_payload_json=(
                    dict(response_payload_json)
                    if response_payload_json is not None
                    else self.response_payload_json
                ),
                outbound_payload_uri=(
                    outbound_payload_uri.strip()
                    if outbound_payload_uri and outbound_payload_uri.strip()
                    else self.outbound_payload_uri
                ),
                error_code=None,
                error_detail=None,
            )
        )

    def mark_retrying(
        self,
        *,
        error_code: str,
        error_detail: str,
        updated_at_utc: datetime,
        http_status_code: int | None = None,
        response_payload_json: JsonDict | None = None,
        outbound_payload_uri: str | None = None,
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        if self.status is not DeliveryStatus.IN_FLIGHT:
            return Result.fail(
                ConflictError(
                    code="DELIVERY_ALREADY_FINALIZED"
                    if self.status is DeliveryStatus.DELIVERED
                    else "INVALID_DELIVERY_TRANSITION",
                    message=(
                        f"Cannot mark delivery '{self.id}' RETRYING from status '{self.status.value}'."
                    ),
                    remediation_hint="Only an active IN_FLIGHT delivery can transition to RETRYING.",
                )
            )
        ts_err = _require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_upd = updated_at_utc.astimezone(UTC)
        if utc_upd < self.created_at_utc or utc_upd < self.updated_at_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP_ORDER",
                    message="updated_at_utc cannot precede created_at_utc or current updated_at_utc.",
                    remediation_hint="Use monotonic UTC clock timestamps when updating delivery status.",
                )
            )
        http_err = _validate_http_status_code(http_status_code)
        if http_err is not None:
            return Result.fail(http_err)
        cleaned_code = error_code.strip() or "DELIVERY_RETRYABLE_ERROR"
        return Result.ok(
            replace(
                self,
                status=DeliveryStatus.RETRYING,
                updated_at_utc=utc_upd,
                lease_expires_at_utc=None,
                http_status_code=(
                    http_status_code if http_status_code is not None else self.http_status_code
                ),
                response_payload_json=(
                    dict(response_payload_json)
                    if response_payload_json is not None
                    else self.response_payload_json
                ),
                outbound_payload_uri=(
                    outbound_payload_uri.strip()
                    if outbound_payload_uri and outbound_payload_uri.strip()
                    else self.outbound_payload_uri
                ),
                error_code=cleaned_code,
                error_detail=error_detail.strip(),
            )
        )

    def mark_failed(
        self,
        *,
        error_code: str,
        error_detail: str,
        failed_at_utc: datetime | None = None,
        http_status_code: int | None = None,
        response_payload_json: JsonDict | None = None,
        outbound_payload_uri: str | None = None,
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        if self.status is not DeliveryStatus.IN_FLIGHT:
            return Result.fail(
                ConflictError(
                    code="DELIVERY_ALREADY_FINALIZED"
                    if self.status is DeliveryStatus.DELIVERED
                    else "INVALID_DELIVERY_TRANSITION",
                    message=(
                        f"Cannot mark delivery '{self.id}' FAILED from status '{self.status.value}'."
                    ),
                    remediation_hint="Only an active IN_FLIGHT delivery can transition to FAILED.",
                )
            )
        utc_fail = self.updated_at_utc
        if failed_at_utc is not None:
            ts_err = _require_aware_utc(failed_at_utc, "failed_at_utc")
            if ts_err is not None:
                return Result.fail(ts_err)
            utc_fail = failed_at_utc.astimezone(UTC)
            if utc_fail < self.created_at_utc or utc_fail < self.updated_at_utc:
                return Result.fail(
                    ValidationError(
                        code="INVALID_TIMESTAMP_ORDER",
                        message="failed_at_utc cannot precede created_at_utc or updated_at_utc.",
                        remediation_hint="Use monotonic UTC clock timestamps when finalizing delivery.",
                    )
                )
        http_err = _validate_http_status_code(http_status_code)
        if http_err is not None:
            return Result.fail(http_err)
        cleaned_code = error_code.strip() or "DELIVERY_FAILED"
        return Result.ok(
            replace(
                self,
                status=DeliveryStatus.FAILED,
                updated_at_utc=utc_fail,
                lease_expires_at_utc=None,
                http_status_code=(
                    http_status_code if http_status_code is not None else self.http_status_code
                ),
                response_payload_json=(
                    dict(response_payload_json)
                    if response_payload_json is not None
                    else self.response_payload_json
                ),
                outbound_payload_uri=(
                    outbound_payload_uri.strip()
                    if outbound_payload_uri and outbound_payload_uri.strip()
                    else self.outbound_payload_uri
                ),
                error_code=cleaned_code,
                error_detail=error_detail.strip(),
            )
        )
