"""Platform audit capability: immutable operator audit log and inbound raw event audit."""

from audit.adapters import (
    DatabaseProviderAuditLogRepository,
    DatabaseProviderRawEventRepository,
    SqlAlchemyAuditLogRepository,
    SqlAlchemyRawEventAuditRepository,
    apply_raw_event_update,
    audit_log_to_domain,
    audit_log_to_record,
    build_lock_raw_event_stmt,
    build_raw_event_by_dedup_stmt,
    build_raw_event_by_sha_stmt,
    duplicate_raw_event_error,
    raw_event_audit_to_domain,
    raw_event_audit_to_record,
    validate_raw_event_update,
)
from audit.domain import (
    ALLOWED_RAW_EVENT_TRANSITIONS,
    INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES,
    AuditIdPrefix,
    OperatorAuditEntry,
    PlatformAuditAction,
    RawEventAudit,
    RawEventStatus,
)
from audit.models import AuditLogRecord, RawEventAuditRecord
from audit.ports import (
    AuditLogRepositoryPort,
    RawEventAuditQueryPort,
    RawEventAuditRepositoryPort,
)

__all__ = [
    "ALLOWED_RAW_EVENT_TRANSITIONS",
    "INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES",
    "AuditIdPrefix",
    "AuditLogRecord",
    "AuditLogRepositoryPort",
    "DatabaseProviderAuditLogRepository",
    "DatabaseProviderRawEventRepository",
    "OperatorAuditEntry",
    "PlatformAuditAction",
    "RawEventAudit",
    "RawEventAuditQueryPort",
    "RawEventAuditRecord",
    "RawEventAuditRepositoryPort",
    "RawEventStatus",
    "SqlAlchemyAuditLogRepository",
    "SqlAlchemyRawEventAuditRepository",
    "apply_raw_event_update",
    "audit_log_to_domain",
    "audit_log_to_record",
    "build_lock_raw_event_stmt",
    "build_raw_event_by_dedup_stmt",
    "build_raw_event_by_sha_stmt",
    "duplicate_raw_event_error",
    "raw_event_audit_to_domain",
    "raw_event_audit_to_record",
    "validate_raw_event_update",
]
