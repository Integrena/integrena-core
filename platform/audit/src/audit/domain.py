"""Pure domain models for immutable operator audit logs and inbound raw event audit."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from types import MappingProxyType

from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    PayloadTooLargeError,
    Result,
    ValidationError,
    generate_id,
    is_valid_sha256,
    require_aware_utc,
    validate_http_status_code,
)

_EMPTY_METADATA: Mapping[str, str] = MappingProxyType({})

# Payloads <= 100 KiB are stored inline in PostgreSQL JSONB for <10ms Support inspection;
# larger payloads spill to Object Storage via bronze_uri / outbound_payload_uri.
INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES = 100 * 1024


class AuditIdPrefix(StrEnum):
    """Canonical entity ID prefixes for audit records."""

    AUDIT_LOG = "ig_aud"
    RAW_EVENT_AUDIT = "ig_raw"


class RawEventStatus(StrEnum):
    """Lifecycle status of an inbound transactional raw_event_audit record."""

    RECEIVED = "RECEIVED"
    NORMALIZED = "NORMALIZED"
    QUARANTINED = "QUARANTINED"
    FAILED = "FAILED"
    REJECTED_UNMAPPED_ROUTE = "REJECTED_UNMAPPED_ROUTE"


class PlatformAuditAction(StrEnum):
    """Industry-agnostic operator mutation actions persisted in the immutable audit log."""

    DELIVERY_REPLAY = "DELIVERY_REPLAY"
    REPLAY_EXECUTE = "REPLAY_EXECUTE"
    CONNECTION_CREATE = "CONNECTION_CREATE"
    CONNECTION_UPDATE = "CONNECTION_UPDATE"
    CONNECTION_DELETE = "CONNECTION_DELETE"
    CONNECTION_ENTITY_UPDATE = "CONNECTION_ENTITY_UPDATE"
    CONNECTION_ENTITY_REMOVE = "CONNECTION_ENTITY_REMOVE"
    CONNECTION_SYNC_TRIGGER = "CONNECTION_SYNC_TRIGGER"
    CONNECTION_SYNC_STOP = "CONNECTION_SYNC_STOP"
    CONNECTION_CHECKPOINT_RESET = "CONNECTION_CHECKPOINT_RESET"
    WORKFLOW_CANCEL = "WORKFLOW_CANCEL"
    WORKFLOW_TERMINATE = "WORKFLOW_TERMINATE"
    SCHEDULE_PAUSE = "SCHEDULE_PAUSE"
    SCHEDULE_UNPAUSE = "SCHEDULE_UNPAUSE"
    SCHEDULE_TRIGGER = "SCHEDULE_TRIGGER"
    NOTIFICATION_DELIVERY_RETRY = "NOTIFICATION_DELIVERY_RETRY"
    NOTIFICATION_ROUTE_UPSERT = "NOTIFICATION_ROUTE_UPSERT"
    NOTIFICATION_ROUTE_DELETE = "NOTIFICATION_ROUTE_DELETE"
    NOTIFICATION_TEST_SEND = "NOTIFICATION_TEST_SEND"
    NOTIFICATION_PREFERENCE_UPDATE = "NOTIFICATION_PREFERENCE_UPDATE"
    PII_RECORD_VIEW = "PII_RECORD_VIEW"
    WEBHOOK_ENDPOINT_CREATE = "WEBHOOK_ENDPOINT_CREATE"
    WEBHOOK_ENDPOINT_UPDATE = "WEBHOOK_ENDPOINT_UPDATE"
    WEBHOOK_ENDPOINT_DELETE = "WEBHOOK_ENDPOINT_DELETE"
    WEBHOOK_ROUTE_CREATE = "WEBHOOK_ROUTE_CREATE"
    WEBHOOK_ROUTE_DELETE = "WEBHOOK_ROUTE_DELETE"
    WEBHOOK_SECRET_ROTATE = "WEBHOOK_SECRET_ROTATE"
    POLICY_CREATE = "POLICY_CREATE"
    POLICY_UPDATE = "POLICY_UPDATE"
    POLICY_DELETE = "POLICY_DELETE"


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


@dataclass(frozen=True)
class OperatorAuditEntry:
    """Immutable audit trail record capturing operator replays, overrides, and admin actions."""

    id: str
    actor_subject: str
    action: str
    resource_type: str
    resource_id: str
    reason: str
    metadata: Mapping[str, str] = field(default_factory=lambda: _EMPTY_METADATA)
    created_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))

    def __post_init__(self) -> None:
        if not self.id.strip():
            raise ValueError("OperatorAuditEntry.id must be non-empty")
        if not self.actor_subject.strip():
            raise ValueError("OperatorAuditEntry.actor_subject must be non-empty")
        if not self.action.strip():
            raise ValueError("OperatorAuditEntry.action must be non-empty")
        if not self.resource_type.strip():
            raise ValueError("OperatorAuditEntry.resource_type must be non-empty")
        if not self.resource_id.strip():
            raise ValueError("OperatorAuditEntry.resource_id must be non-empty")
        if not self.reason.strip():
            raise ValueError("OperatorAuditEntry.reason must be non-empty")
        if self.created_at_utc.tzinfo is None or self.created_at_utc.utcoffset() is None:
            raise ValueError("OperatorAuditEntry.created_at_utc must be timezone-aware UTC")
        object.__setattr__(self, "created_at_utc", self.created_at_utc.astimezone(UTC))
        frozen_meta: dict[str, str] = {}
        for k, v in self.metadata.items():
            if not isinstance(k, str) or not isinstance(v, str):
                raise ValueError("OperatorAuditEntry.metadata keys and values must be strings")
            frozen_meta[k] = v
        object.__setattr__(self, "metadata", MappingProxyType(frozen_meta))

    @classmethod
    def create(
        cls,
        *,
        actor_subject: str,
        action: str,
        resource_type: str,
        resource_id: str,
        reason: str,
        metadata: Mapping[str, str] | None = None,
        created_at_utc: datetime | None = None,
    ) -> OperatorAuditEntry:
        return cls(
            id=generate_id(AuditIdPrefix.AUDIT_LOG),
            actor_subject=actor_subject.strip(),
            action=action.strip(),
            resource_type=resource_type.strip(),
            resource_id=resource_id.strip(),
            reason=reason.strip(),
            metadata=MappingProxyType(dict(metadata)) if metadata else _EMPTY_METADATA,
            created_at_utc=created_at_utc or datetime.now(UTC),
        )


@dataclass(frozen=True)
class RawEventAudit:
    """Inbound transactional raw request/response audit record stored in PostgreSQL."""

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
        if not is_valid_sha256(digest):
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
        ts_err = require_aware_utc(received_at_utc, "received_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        http_err = validate_http_status_code(http_status_code)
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
                id=(
                    event_id.strip()
                    if event_id and event_id.strip()
                    else generate_id(AuditIdPrefix.RAW_EVENT_AUDIT)
                ),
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
        ts_err = require_aware_utc(processed_at_utc, "processed_at_utc")
        if ts_err is not None:
            return ts_err
        if processed_at_utc.astimezone(UTC) < self.received_at_utc:
            return ValidationError(
                code="INVALID_TIMESTAMP_ORDER",
                message="processed_at_utc cannot precede received_at_utc.",
                remediation_hint="Use monotonic UTC clock timestamps when processing inbound events.",
            )
        return validate_http_status_code(http_status_code)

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
                    remediation_hint="Provide a structured quarantine reason code.",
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
