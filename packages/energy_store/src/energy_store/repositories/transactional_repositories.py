"""Explicit SQLAlchemy Data Mapper repositories for transactional entities, GEM, and Delivery Ledger."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import UTC, datetime

from sqlalchemy import Select, desc, select
from sqlalchemy.dialects.postgresql import Insert as PgInsert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from canonical import (
    ALLOWED_RAW_EVENT_TRANSITIONS,
    ALLOWED_SERVICE_ORDER_TRANSITIONS,
    ALLOWED_WORK_ORDER_TRANSITIONS,
    DEFAULT_DELIVERY_LEASE_SECONDS,
    DeliveryClaimOutcome,
    DeliveryClaimResult,
    DeliveryLedgerEntry,
    DeliveryLedgerRepositoryPort,
    DeliverySourceRefType,
    DeliveryStatus,
    DeliveryTransport,
    GemEntityType,
    GlobalEntityMapEntry,
    GlobalEntityMapRepositoryPort,
    IdempotencyPayloadMismatchError,
    RawEventAudit,
    RawEventAuditRepositoryPort,
    RawEventStatus,
    ServiceOrder,
    ServiceOrderRepositoryPort,
    ServiceOrderStatus,
    ServiceOrderType,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderRepositoryPort,
    WorkOrderStatus,
)
from database.exceptions import DuplicateEntityError, ForeignKeyViolationError
from database.interceptors import intercept_db_errors
from energy_store.models import (
    DeliveryLedgerRecord,
    GlobalEntityMapRecord,
    RawEventAuditRecord,
    ServiceOrderRecord,
    WorkOrderRecord,
)
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
)

_MAX_SOURCE_REF_LIMIT = 5000


def raw_event_audit_to_domain(record: RawEventAuditRecord) -> RawEventAudit:
    return RawEventAudit(
        id=record.id,
        source_system=record.source_system,
        event_type=record.event_type,
        payload_sha256=record.payload_sha256,
        payload_bytes=record.payload_bytes,
        status=RawEventStatus(record.status),
        received_at_utc=record.received_at_utc,
        external_dedup_key=record.external_dedup_key,
        correlation_id=record.correlation_id,
        http_status_code=record.http_status_code,
        request_payload_json=(
            dict(record.request_payload_json) if record.request_payload_json is not None else None
        ),
        response_payload_json=(
            dict(record.response_payload_json) if record.response_payload_json is not None else None
        ),
        bronze_uri=record.bronze_uri,
        quarantine_reason_code=record.quarantine_reason_code,
        processed_at_utc=record.processed_at_utc,
    )


def raw_event_audit_to_record(event: RawEventAudit) -> RawEventAuditRecord:
    return RawEventAuditRecord(
        id=event.id,
        source_system=event.source_system,
        event_type=event.event_type,
        external_dedup_key=event.external_dedup_key,
        correlation_id=event.correlation_id,
        payload_sha256=event.payload_sha256,
        payload_bytes=event.payload_bytes,
        http_status_code=event.http_status_code,
        request_payload_json=(
            dict(event.request_payload_json) if event.request_payload_json is not None else None
        ),
        response_payload_json=(
            dict(event.response_payload_json) if event.response_payload_json is not None else None
        ),
        bronze_uri=event.bronze_uri,
        status=event.status.value,
        quarantine_reason_code=event.quarantine_reason_code,
        received_at_utc=event.received_at_utc,
        processed_at_utc=event.processed_at_utc,
    )


def gem_entry_to_domain(record: GlobalEntityMapRecord) -> GlobalEntityMapEntry:
    return GlobalEntityMapEntry(
        id=record.id,
        entity_type=GemEntityType(record.entity_type),
        canonical_id=record.canonical_id,
        external_system=record.external_system,
        external_id=record.external_id,
        last_synced_hash=record.last_synced_hash,
        last_synced_at_utc=record.last_synced_at_utc,
        created_at_utc=record.created_at_utc,
        updated_at_utc=record.updated_at_utc,
    )


def gem_entry_to_record(entry: GlobalEntityMapEntry) -> GlobalEntityMapRecord:
    return GlobalEntityMapRecord(
        id=entry.id,
        entity_type=entry.entity_type.value,
        canonical_id=entry.canonical_id,
        external_system=entry.external_system,
        external_id=entry.external_id,
        last_synced_hash=entry.last_synced_hash,
        last_synced_at_utc=entry.last_synced_at_utc,
        created_at_utc=entry.created_at_utc,
        updated_at_utc=entry.updated_at_utc,
    )


def service_order_to_domain(record: ServiceOrderRecord) -> ServiceOrder:
    return ServiceOrder(
        id=record.id,
        external_order_id=record.external_order_id,
        service_point_id=record.service_point_id,
        order_type=ServiceOrderType(record.order_type),
        status=ServiceOrderStatus(record.status),
        requested_at_utc=record.requested_at_utc,
        updated_at_utc=record.updated_at_utc,
        meter_serial=record.meter_serial,
        premise_id=record.premise_id,
        correlation_id=record.correlation_id,
        source_event_id=record.source_event_id,
        source_connection_id=record.source_connection_id,
        payload=dict(record.payload_json),
        scheduled_at_utc=record.scheduled_at_utc,
        completed_at_utc=record.completed_at_utc,
    )


def service_order_to_record(order: ServiceOrder) -> ServiceOrderRecord:
    return ServiceOrderRecord(
        id=order.id,
        external_order_id=order.external_order_id,
        service_point_id=order.service_point_id,
        order_type=order.order_type.value,
        status=order.status.value,
        meter_serial=order.meter_serial,
        premise_id=order.premise_id,
        correlation_id=order.correlation_id,
        source_event_id=order.source_event_id,
        source_connection_id=order.source_connection_id,
        payload_json=dict(order.payload),
        requested_at_utc=order.requested_at_utc,
        scheduled_at_utc=order.scheduled_at_utc,
        completed_at_utc=order.completed_at_utc,
        updated_at_utc=order.updated_at_utc,
    )


def work_order_to_domain(record: WorkOrderRecord) -> WorkOrder:
    return WorkOrder(
        id=record.id,
        external_work_order_id=record.external_work_order_id,
        service_point_id=record.service_point_id,
        work_type=record.work_type,
        status=WorkOrderStatus(record.status),
        priority=WorkOrderPriority(record.priority),
        created_at_utc=record.created_at_utc,
        updated_at_utc=record.updated_at_utc,
        meter_serial=record.meter_serial,
        premise_id=record.premise_id,
        assigned_crew=record.assigned_crew,
        correlation_id=record.correlation_id,
        source_event_id=record.source_event_id,
        source_connection_id=record.source_connection_id,
        payload=dict(record.payload_json),
        completed_at_utc=record.completed_at_utc,
    )


def work_order_to_record(order: WorkOrder) -> WorkOrderRecord:
    return WorkOrderRecord(
        id=order.id,
        external_work_order_id=order.external_work_order_id,
        service_point_id=order.service_point_id,
        work_type=order.work_type,
        status=order.status.value,
        priority=int(order.priority),
        meter_serial=order.meter_serial,
        premise_id=order.premise_id,
        assigned_crew=order.assigned_crew,
        correlation_id=order.correlation_id,
        source_event_id=order.source_event_id,
        source_connection_id=order.source_connection_id,
        payload_json=dict(order.payload),
        created_at_utc=order.created_at_utc,
        completed_at_utc=order.completed_at_utc,
        updated_at_utc=order.updated_at_utc,
    )


def delivery_ledger_to_domain(record: DeliveryLedgerRecord) -> DeliveryLedgerEntry:
    return DeliveryLedgerEntry(
        id=record.id,
        idempotency_key=record.idempotency_key,
        target_system=record.target_system,
        transport=DeliveryTransport(record.transport),
        source_ref_type=DeliverySourceRefType(record.source_ref_type),
        source_ref_id=record.source_ref_id,
        status=DeliveryStatus(record.status),
        attempt_count=record.attempt_count,
        payload_sha256=record.payload_sha256,
        record_count=record.record_count,
        created_at_utc=record.created_at_utc,
        updated_at_utc=record.updated_at_utc,
        correlation_id=record.correlation_id,
        lease_expires_at_utc=record.lease_expires_at_utc,
        http_status_code=record.http_status_code,
        external_ack_id=record.external_ack_id,
        request_payload_json=(
            dict(record.request_payload_json) if record.request_payload_json is not None else None
        ),
        response_payload_json=(
            dict(record.response_payload_json) if record.response_payload_json is not None else None
        ),
        outbound_payload_uri=record.outbound_payload_uri,
        error_code=record.error_code,
        error_detail=record.error_detail,
        delivered_at_utc=record.delivered_at_utc,
    )


def delivery_ledger_to_record(entry: DeliveryLedgerEntry) -> DeliveryLedgerRecord:
    return DeliveryLedgerRecord(
        id=entry.id,
        idempotency_key=entry.idempotency_key,
        target_system=entry.target_system,
        transport=entry.transport.value,
        source_ref_type=entry.source_ref_type.value,
        source_ref_id=entry.source_ref_id,
        correlation_id=entry.correlation_id,
        status=entry.status.value,
        attempt_count=entry.attempt_count,
        lease_expires_at_utc=entry.lease_expires_at_utc,
        http_status_code=entry.http_status_code,
        external_ack_id=entry.external_ack_id,
        payload_sha256=entry.payload_sha256,
        request_payload_json=(
            dict(entry.request_payload_json) if entry.request_payload_json is not None else None
        ),
        response_payload_json=(
            dict(entry.response_payload_json) if entry.response_payload_json is not None else None
        ),
        outbound_payload_uri=entry.outbound_payload_uri,
        error_code=entry.error_code,
        error_detail=entry.error_detail,
        record_count=entry.record_count,
        created_at_utc=entry.created_at_utc,
        updated_at_utc=entry.updated_at_utc,
        delivered_at_utc=entry.delivered_at_utc,
    )


# ---------------------------------------------------------------------------
# Pure Functional Core: SQL Builders, Transition/Fencing Guards & Field Mappers
# ---------------------------------------------------------------------------


def build_raw_event_by_sha_stmt(payload_sha256: str) -> Select[RawEventAuditRecord]:
    return (
        select(RawEventAuditRecord)
        .where(RawEventAuditRecord.payload_sha256 == payload_sha256.strip().lower())
        .order_by(RawEventAuditRecord.received_at_utc.desc())
        .limit(1)
    )


def build_raw_event_by_dedup_stmt(
    *, source_system: str, event_type: str, external_dedup_key: str
) -> Select[RawEventAuditRecord]:
    return select(RawEventAuditRecord).where(
        RawEventAuditRecord.source_system == source_system.strip(),
        RawEventAuditRecord.event_type == event_type.strip(),
        RawEventAuditRecord.external_dedup_key == external_dedup_key.strip(),
    )


def build_lock_raw_event_stmt(event_id: str) -> Select[RawEventAuditRecord]:
    return (
        select(RawEventAuditRecord)
        .where(RawEventAuditRecord.id == event_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )


def validate_raw_event_update(
    existing: RawEventAuditRecord, event: RawEventAudit
) -> DomainError | None:
    if existing.payload_sha256 != event.payload_sha256:
        return ConflictError(
            code="RAW_EVENT_PAYLOAD_IMMUTABLE",
            message=(
                f"Cannot mutate payload_sha256 on RawEventAudit '{event.id}' "
                f"({existing.payload_sha256} != {event.payload_sha256})."
            ),
            remediation_hint="Inbound raw audit payloads are immutable once persisted.",
        )
    current_status = RawEventStatus(existing.status)
    if (
        event.status is not current_status
        and event.status not in ALLOWED_RAW_EVENT_TRANSITIONS[current_status]
    ):
        return ConflictError(
            code="INVALID_RAW_EVENT_TRANSITION",
            message=(
                f"Cannot transition persisted RawEventAudit '{event.id}' from "
                f"{current_status.value} to {event.status.value}."
            ),
            remediation_hint="NORMALIZED raw events are terminal and cannot regress.",
        )
    return None


def apply_raw_event_update(existing: RawEventAuditRecord, event: RawEventAudit) -> None:
    existing.status = event.status.value
    existing.http_status_code = event.http_status_code
    existing.response_payload_json = (
        dict(event.response_payload_json) if event.response_payload_json is not None else None
    )
    existing.quarantine_reason_code = event.quarantine_reason_code
    existing.processed_at_utc = event.processed_at_utc


def build_gem_by_external_stmt(
    *, entity_type: GemEntityType, external_system: str, external_id: str
) -> Select[GlobalEntityMapRecord]:
    return select(GlobalEntityMapRecord).where(
        GlobalEntityMapRecord.entity_type == entity_type.value,
        GlobalEntityMapRecord.external_system == external_system.strip().lower(),
        GlobalEntityMapRecord.external_id == external_id.strip(),
    )


def build_gem_by_canonical_stmt(
    *, entity_type: GemEntityType, canonical_id: str, external_system: str
) -> Select[GlobalEntityMapRecord]:
    return select(GlobalEntityMapRecord).where(
        GlobalEntityMapRecord.entity_type == entity_type.value,
        GlobalEntityMapRecord.canonical_id == canonical_id.strip(),
        GlobalEntityMapRecord.external_system == external_system.strip().lower(),
    )


def build_gem_list_stmt(
    *, entity_type: GemEntityType, canonical_id: str
) -> Select[GlobalEntityMapRecord]:
    return (
        select(GlobalEntityMapRecord)
        .where(
            GlobalEntityMapRecord.entity_type == entity_type.value,
            GlobalEntityMapRecord.canonical_id == canonical_id.strip(),
        )
        .order_by(GlobalEntityMapRecord.external_system.asc())
    )


def build_gem_insert_stmt(entry: GlobalEntityMapEntry) -> PgInsert:
    return (
        pg_insert(GlobalEntityMapRecord)
        .values(
            id=entry.id,
            entity_type=entry.entity_type.value,
            canonical_id=entry.canonical_id,
            external_system=entry.external_system,
            external_id=entry.external_id,
            last_synced_hash=entry.last_synced_hash,
            last_synced_at_utc=entry.last_synced_at_utc,
            created_at_utc=entry.created_at_utc,
            updated_at_utc=entry.updated_at_utc,
        )
        .on_conflict_do_nothing(index_elements=["entity_type", "canonical_id", "external_system"])
    )


def build_lock_gem_stmt(
    *, entity_type: GemEntityType, canonical_id: str, external_system: str
) -> Select[GlobalEntityMapRecord]:
    return (
        select(GlobalEntityMapRecord)
        .where(
            GlobalEntityMapRecord.entity_type == entity_type.value,
            GlobalEntityMapRecord.canonical_id == canonical_id.strip(),
            GlobalEntityMapRecord.external_system == external_system.strip().lower(),
        )
        .with_for_update()
        .execution_options(populate_existing=True)
    )


def validate_gem_upsert(
    existing: GlobalEntityMapRecord, entry: GlobalEntityMapEntry
) -> DomainError | None:
    if existing.external_id != entry.external_id:
        return ConflictError(
            code="GEM_EXTERNAL_ID_IMMUTABLE",
            message=(
                f"GEM mapping for ({entry.entity_type.value}, {entry.canonical_id}, "
                f"{entry.external_system}) is already bound to external_id "
                f"'{existing.external_id}' and cannot be silently overwritten with "
                f"'{entry.external_id}'."
            ),
            remediation_hint="Use reassign_external_id() for an audited cross-system ID reassignment.",
        )
    if entry.updated_at_utc < existing.updated_at_utc:
        return ConflictError(
            code="STALE_GEM_UPDATE",
            message=(
                f"Incoming GEM entry updated_at_utc ({entry.updated_at_utc.isoformat()}) "
                f"precedes persisted state ({existing.updated_at_utc.isoformat()})."
            ),
            remediation_hint="Discard stale out-of-order GEM sync updates.",
        )
    return None


def apply_gem_sync_update(existing: GlobalEntityMapRecord, entry: GlobalEntityMapEntry) -> None:
    if entry.last_synced_hash is not None:
        existing.last_synced_hash = entry.last_synced_hash
        existing.last_synced_at_utc = entry.last_synced_at_utc
    existing.updated_at_utc = entry.updated_at_utc


def apply_gem_reassignment(
    existing: GlobalEntityMapRecord, reassigned: GlobalEntityMapEntry
) -> None:
    existing.external_id = reassigned.external_id
    existing.last_synced_hash = reassigned.last_synced_hash
    existing.last_synced_at_utc = reassigned.last_synced_at_utc
    existing.updated_at_utc = reassigned.updated_at_utc


def duplicate_raw_event_error(event: RawEventAudit) -> DomainError:
    return ConflictError(
        code="DUPLICATE_RAW_EVENT",
        message=(
            f"Inbound event already exists for source='{event.source_system}', "
            f"event_type='{event.event_type}', dedup_key='{event.external_dedup_key}'."
        ),
        remediation_hint="Fetch existing RawEventAudit by external_dedup_key or id for idempotent replay.",
    )


def gem_conflict_error(
    *,
    entity_type: GemEntityType,
    external_system: str,
    external_id: str,
    constraint_name: str | None = None,
) -> DomainError:
    return ConflictError(
        code="GEM_CONFLICT",
        message=(
            f"GEM external_id '{external_id}' for '{external_system}' "
            f"({entity_type.value}) violates '{constraint_name or 'unique'}' "
            "and is already mapped to another canonical entity."
        ),
        remediation_hint="Inspect global_entity_map for conflicting cross-system ID assignments.",
    )


def gem_not_found_error(
    *, entity_type: GemEntityType, canonical_id: str, external_system: str
) -> DomainError:
    return NotFoundError(
        code="GEM_NOT_FOUND",
        message=f"No GEM mapping found for ({entity_type.value}, {canonical_id}, {external_system}).",
        remediation_hint="Create the initial GEM mapping via upsert() before reassigning.",
    )


def entity_conflict_error(*, code: str, entity_label: str, entity_id: str) -> DomainError:
    return ConflictError(
        code=code,
        message=f"{entity_label} id '{entity_id}' conflicts with an existing row.",
        remediation_hint=f"Let {entity_label} factory allocate a fresh canonical ID.",
    )


def upsert_race_error(*, code: str, entity_label: str, key_value: str) -> DomainError:
    return TransientError(
        code=code,
        message=f"Conflicting {entity_label} '{key_value}' vanished during lock acquisition.",
        remediation_hint=f"Retry {entity_label} operation.",
    )


def delivery_not_found_error(delivery_id: str) -> DomainError:
    return NotFoundError(
        code="DELIVERY_NOT_FOUND",
        message=f"Delivery ledger entry '{delivery_id}' does not exist.",
        remediation_hint="Run Phase 1 claim_in_flight before finalizing.",
    )


def validate_delivery_final_input(entry: DeliveryLedgerEntry) -> DomainError | None:
    if entry.status is DeliveryStatus.IN_FLIGHT:
        return ValidationError(
            code="INVALID_DELIVERY_TRANSITION",
            message="update_final() cannot transition a delivery ledger row back to IN_FLIGHT.",
            remediation_hint="Use claim_in_flight() to reclaim FAILED/RETRYING rows.",
        )
    return None


def invalid_source_event_error(*, source_event_id: str | None, entity_label: str) -> DomainError:
    return ValidationError(
        code="INVALID_SOURCE_EVENT_REFERENCE",
        message=(
            f"Referenced source_event_id '{source_event_id}' does not exist in raw_event_audit."
        ),
        remediation_hint=(
            f"Persist RawEventAudit before referencing source_event_id on {entity_label}."
        ),
    )


def build_service_order_by_external_stmt(external_order_id: str) -> Select[ServiceOrderRecord]:
    return select(ServiceOrderRecord).where(
        ServiceOrderRecord.external_order_id == external_order_id.strip()
    )


def build_service_order_insert_stmt(order: ServiceOrder) -> PgInsert:
    return (
        pg_insert(ServiceOrderRecord)
        .values(
            id=order.id,
            external_order_id=order.external_order_id,
            service_point_id=order.service_point_id,
            order_type=order.order_type.value,
            status=order.status.value,
            meter_serial=order.meter_serial,
            premise_id=order.premise_id,
            correlation_id=order.correlation_id,
            source_event_id=order.source_event_id,
            source_connection_id=order.source_connection_id,
            payload_json=dict(order.payload),
            requested_at_utc=order.requested_at_utc,
            scheduled_at_utc=order.scheduled_at_utc,
            completed_at_utc=order.completed_at_utc,
            updated_at_utc=order.updated_at_utc,
        )
        .on_conflict_do_nothing(index_elements=["external_order_id"])
    )


def build_lock_service_order_stmt(external_order_id: str) -> Select[ServiceOrderRecord]:
    return (
        select(ServiceOrderRecord)
        .where(ServiceOrderRecord.external_order_id == external_order_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )


def validate_service_order_upsert(
    existing: ServiceOrderRecord, order: ServiceOrder
) -> DomainError | None:
    if order.updated_at_utc < existing.updated_at_utc:
        return ConflictError(
            code="STALE_ORDER_UPDATE",
            message=(
                f"Incoming ServiceOrder '{order.external_order_id}' updated_at_utc "
                f"({order.updated_at_utc.isoformat()}) precedes persisted state "
                f"({existing.updated_at_utc.isoformat()})."
            ),
            remediation_hint="Discard stale out-of-order CIS webhook updates.",
        )
    current_status = ServiceOrderStatus(existing.status)
    if (
        order.status is not current_status
        and order.status not in ALLOWED_SERVICE_ORDER_TRANSITIONS[current_status]
    ):
        return ConflictError(
            code="INVALID_SERVICE_ORDER_TRANSITION",
            message=(
                f"Cannot regress persisted ServiceOrder '{order.external_order_id}' "
                f"from {current_status.value} to {order.status.value}."
            ),
            remediation_hint="Terminal ServiceOrder statuses (COMPLETED/CANCELLED) cannot regress.",
        )
    return None


def apply_service_order_update(existing: ServiceOrderRecord, order: ServiceOrder) -> None:
    existing.service_point_id = order.service_point_id
    existing.order_type = order.order_type.value
    existing.status = order.status.value
    existing.meter_serial = order.meter_serial
    existing.premise_id = order.premise_id
    existing.correlation_id = order.correlation_id
    existing.source_event_id = order.source_event_id
    if order.source_connection_id is not None:
        existing.source_connection_id = order.source_connection_id
    existing.payload_json = dict(order.payload)
    existing.scheduled_at_utc = order.scheduled_at_utc
    existing.completed_at_utc = order.completed_at_utc
    existing.updated_at_utc = order.updated_at_utc


def build_work_order_by_external_stmt(external_work_order_id: str) -> Select[WorkOrderRecord]:
    return select(WorkOrderRecord).where(
        WorkOrderRecord.external_work_order_id == external_work_order_id.strip()
    )


def build_work_order_insert_stmt(order: WorkOrder) -> PgInsert:
    return (
        pg_insert(WorkOrderRecord)
        .values(
            id=order.id,
            external_work_order_id=order.external_work_order_id,
            service_point_id=order.service_point_id,
            work_type=order.work_type,
            status=order.status.value,
            priority=int(order.priority),
            meter_serial=order.meter_serial,
            premise_id=order.premise_id,
            assigned_crew=order.assigned_crew,
            correlation_id=order.correlation_id,
            source_event_id=order.source_event_id,
            source_connection_id=order.source_connection_id,
            payload_json=dict(order.payload),
            created_at_utc=order.created_at_utc,
            completed_at_utc=order.completed_at_utc,
            updated_at_utc=order.updated_at_utc,
        )
        .on_conflict_do_nothing(index_elements=["external_work_order_id"])
    )


def build_lock_work_order_stmt(external_work_order_id: str) -> Select[WorkOrderRecord]:
    return (
        select(WorkOrderRecord)
        .where(WorkOrderRecord.external_work_order_id == external_work_order_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )


def validate_work_order_upsert(existing: WorkOrderRecord, order: WorkOrder) -> DomainError | None:
    if order.updated_at_utc < existing.updated_at_utc:
        return ConflictError(
            code="STALE_ORDER_UPDATE",
            message=(
                f"Incoming WorkOrder '{order.external_work_order_id}' updated_at_utc "
                f"({order.updated_at_utc.isoformat()}) precedes persisted state "
                f"({existing.updated_at_utc.isoformat()})."
            ),
            remediation_hint="Discard stale out-of-order field system webhook updates.",
        )
    current_status = WorkOrderStatus(existing.status)
    if (
        order.status is not current_status
        and order.status not in ALLOWED_WORK_ORDER_TRANSITIONS[current_status]
    ):
        return ConflictError(
            code="INVALID_WORK_ORDER_TRANSITION",
            message=(
                f"Cannot regress persisted WorkOrder '{order.external_work_order_id}' "
                f"from {current_status.value} to {order.status.value}."
            ),
            remediation_hint="Terminal WorkOrder statuses (COMPLETED/CANCELLED) cannot regress.",
        )
    return None


def apply_work_order_update(existing: WorkOrderRecord, order: WorkOrder) -> None:
    existing.service_point_id = order.service_point_id
    existing.work_type = order.work_type
    existing.status = order.status.value
    existing.priority = int(order.priority)
    existing.meter_serial = order.meter_serial
    existing.premise_id = order.premise_id
    existing.assigned_crew = order.assigned_crew
    existing.correlation_id = order.correlation_id
    existing.source_event_id = order.source_event_id
    if order.source_connection_id is not None:
        existing.source_connection_id = order.source_connection_id
    existing.payload_json = dict(order.payload)
    existing.completed_at_utc = order.completed_at_utc
    existing.updated_at_utc = order.updated_at_utc


def validate_delivery_claim_input(
    entry: DeliveryLedgerEntry, *, now_utc: datetime | None
) -> Result[datetime, DomainError]:
    if entry.status is not DeliveryStatus.IN_FLIGHT:
        return Result.fail(
            ValidationError(
                code="INVALID_CLAIM_STATE",
                message="Phase 1 claim_in_flight requires DeliveryStatus.IN_FLIGHT.",
                remediation_hint="Construct entry via DeliveryLedgerEntry.in_flight(...).",
            )
        )
    ts_candidate = now_utc if now_utc is not None else entry.created_at_utc
    if ts_candidate.tzinfo is None or ts_candidate.utcoffset() is None:
        return Result.fail(
            ValidationError(
                code="NAIVE_TIMESTAMP",
                message="now_utc must be timezone-aware UTC.",
                remediation_hint="Pass an explicit UTC datetime to claim_in_flight().",
            )
        )
    return Result.ok(ts_candidate.astimezone(UTC))


def build_delivery_by_key_stmt(idempotency_key: str) -> Select[DeliveryLedgerRecord]:
    return select(DeliveryLedgerRecord).where(
        DeliveryLedgerRecord.idempotency_key == idempotency_key.strip()
    )


def build_delivery_by_source_ref_stmt(
    *, source_ref_type: DeliverySourceRefType, source_ref_id: str, limit: int = 500
) -> Select[DeliveryLedgerRecord]:
    bounded = max(1, min(limit, _MAX_SOURCE_REF_LIMIT))
    return (
        select(DeliveryLedgerRecord)
        .where(
            DeliveryLedgerRecord.source_ref_type == source_ref_type.value,
            DeliveryLedgerRecord.source_ref_id == source_ref_id.strip(),
        )
        .order_by(DeliveryLedgerRecord.created_at_utc.asc())
        .limit(bounded)
    )


def build_delivery_insert_stmt(entry: DeliveryLedgerEntry) -> PgInsert:
    return (
        pg_insert(DeliveryLedgerRecord)
        .values(
            id=entry.id,
            idempotency_key=entry.idempotency_key,
            target_system=entry.target_system,
            transport=entry.transport.value,
            source_ref_type=entry.source_ref_type.value,
            source_ref_id=entry.source_ref_id,
            correlation_id=entry.correlation_id,
            status=entry.status.value,
            attempt_count=entry.attempt_count,
            lease_expires_at_utc=entry.lease_expires_at_utc,
            http_status_code=entry.http_status_code,
            external_ack_id=entry.external_ack_id,
            payload_sha256=entry.payload_sha256,
            request_payload_json=(
                dict(entry.request_payload_json) if entry.request_payload_json is not None else None
            ),
            response_payload_json=(
                dict(entry.response_payload_json)
                if entry.response_payload_json is not None
                else None
            ),
            outbound_payload_uri=entry.outbound_payload_uri,
            error_code=entry.error_code,
            error_detail=entry.error_detail,
            record_count=entry.record_count,
            created_at_utc=entry.created_at_utc,
            updated_at_utc=entry.updated_at_utc,
            delivered_at_utc=entry.delivered_at_utc,
        )
        .on_conflict_do_nothing(index_elements=["idempotency_key"])
    )


def build_lock_delivery_by_key_stmt(idempotency_key: str) -> Select[DeliveryLedgerRecord]:
    return (
        select(DeliveryLedgerRecord)
        .where(DeliveryLedgerRecord.idempotency_key == idempotency_key)
        .with_for_update()
        .execution_options(populate_existing=True)
    )


def build_lock_delivery_by_id_stmt(delivery_id: str) -> Select[DeliveryLedgerRecord]:
    return (
        select(DeliveryLedgerRecord)
        .where(DeliveryLedgerRecord.id == delivery_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )


def evaluate_existing_delivery_claim(
    existing: DeliveryLedgerRecord,
    incoming: DeliveryLedgerEntry,
    *,
    current_utc: datetime,
) -> Result[DeliveryClaimResult, DomainError]:
    if (
        existing.payload_sha256 != incoming.payload_sha256
        or existing.target_system != incoming.target_system
    ):
        return Result.fail(
            IdempotencyPayloadMismatchError(
                code="IDEMPOTENCY_KEY_PAYLOAD_MISMATCH",
                message=(
                    f"Idempotency key '{incoming.idempotency_key}' already exists for "
                    f"target='{existing.target_system}', sha256='{existing.payload_sha256}' "
                    f"(incoming target='{incoming.target_system}', sha256='{incoming.payload_sha256}')."
                ),
                remediation_hint="Generate a distinct idempotency_key when payload or target_system changes.",
            )
        )

    existing_domain = delivery_ledger_to_domain(existing)
    if existing_domain.status is DeliveryStatus.DELIVERED:
        return Result.ok(
            DeliveryClaimResult(
                entry=existing_domain,
                outcome=DeliveryClaimOutcome.ALREADY_DELIVERED,
            )
        )

    if existing_domain.status is DeliveryStatus.IN_FLIGHT:
        outcome = (
            DeliveryClaimOutcome.STALE_IN_FLIGHT_REQUIRES_RECONCILIATION
            if existing_domain.is_lease_expired(now_utc=current_utc)
            else DeliveryClaimOutcome.ALREADY_IN_FLIGHT
        )
        return Result.ok(DeliveryClaimResult(entry=existing_domain, outcome=outcome))

    lease_seconds = (
        max(1, int((incoming.lease_expires_at_utc - incoming.created_at_utc).total_seconds()))
        if incoming.lease_expires_at_utc is not None
        else DEFAULT_DELIVERY_LEASE_SECONDS
    )
    reclaimed_res = existing_domain.reclaim_in_flight(
        claimed_at_utc=current_utc,
        lease_seconds=lease_seconds,
        request_payload_json=incoming.request_payload_json,
        outbound_payload_uri=incoming.outbound_payload_uri,
    )
    if reclaimed_res.is_err:
        return Result.fail(reclaimed_res.unwrap_err())
    return Result.ok(
        DeliveryClaimResult(
            entry=reclaimed_res.unwrap(),
            outcome=DeliveryClaimOutcome.RECLAIMED_AFTER_FAILURE,
        )
    )


def apply_delivery_reclaim_update(
    existing: DeliveryLedgerRecord, reclaimed: DeliveryLedgerEntry
) -> None:
    existing.status = reclaimed.status.value
    existing.attempt_count = reclaimed.attempt_count
    existing.updated_at_utc = reclaimed.updated_at_utc
    existing.lease_expires_at_utc = reclaimed.lease_expires_at_utc
    existing.http_status_code = None
    existing.external_ack_id = None
    existing.request_payload_json = (
        dict(reclaimed.request_payload_json) if reclaimed.request_payload_json is not None else None
    )
    existing.response_payload_json = None
    existing.outbound_payload_uri = reclaimed.outbound_payload_uri
    existing.error_code = None
    existing.error_detail = None
    existing.delivered_at_utc = None


def validate_delivery_final_update(
    existing: DeliveryLedgerRecord, entry: DeliveryLedgerEntry
) -> DomainError | None:
    if existing.status == DeliveryStatus.DELIVERED.value:
        return ConflictError(
            code="DELIVERY_ALREADY_FINALIZED",
            message=f"Delivery ledger entry '{entry.id}' is already DELIVERED.",
            remediation_hint="Immutable DELIVERED receipts cannot be overwritten.",
        )
    if existing.status != DeliveryStatus.IN_FLIGHT.value:
        return ConflictError(
            code="INVALID_DELIVERY_TRANSITION",
            message=(
                f"Cannot finalize delivery '{entry.id}' from status '{existing.status}' "
                "(must be IN_FLIGHT)."
            ),
            remediation_hint="Re-claim FAILED/RETRYING entries before finalizing.",
        )
    if existing.attempt_count != entry.attempt_count:
        return ConflictError(
            code="STALE_DELIVERY_ATTEMPT",
            message=(
                f"Delivery '{entry.id}' is on attempt {existing.attempt_count}, "
                f"rejecting stale finalization for attempt {entry.attempt_count}."
            ),
            remediation_hint="Discard stale worker attempt; a newer attempt owns the lease.",
        )
    return None


def apply_delivery_final_update(existing: DeliveryLedgerRecord, entry: DeliveryLedgerEntry) -> None:
    existing.status = entry.status.value
    existing.updated_at_utc = entry.updated_at_utc
    existing.lease_expires_at_utc = None
    existing.http_status_code = entry.http_status_code
    existing.external_ack_id = entry.external_ack_id
    existing.response_payload_json = (
        dict(entry.response_payload_json) if entry.response_payload_json is not None else None
    )
    existing.outbound_payload_uri = entry.outbound_payload_uri or existing.outbound_payload_uri
    existing.error_code = entry.error_code
    existing.error_detail = entry.error_detail
    existing.delivered_at_utc = entry.delivered_at_utc


# ---------------------------------------------------------------------------
# PostgreSQL AsyncSession Repository Adapters (DRY Thin Imperative Shell)
# ---------------------------------------------------------------------------


async def _fetch_by_pk_mapped[RecordT, DomainT](
    session: AsyncSession,
    model_cls: type[RecordT],
    pk: str,
    mapper: Callable[[RecordT], DomainT],
) -> DomainT | None:
    record = await session.get(model_cls, pk.strip())
    return None if record is None else mapper(record)


async def _fetch_one_mapped[RecordT, DomainT](
    session: AsyncSession,
    stmt: Select[RecordT],
    mapper: Callable[[RecordT], DomainT],
) -> DomainT | None:
    record = (await session.execute(stmt)).scalar_one_or_none()
    return None if record is None else mapper(record)


async def _fetch_all_mapped[RecordT, DomainT](
    session: AsyncSession,
    stmt: Select[RecordT],
    mapper: Callable[[RecordT], DomainT],
) -> list[DomainT]:
    rows = (await session.execute(stmt)).scalars().all()
    return [mapper(row) for row in rows]


def _order_fk_error(
    exc: ForeignKeyViolationError,
    *,
    entity_label: str,
    source_event_id: str | None,
    source_connection_id: str | None,
) -> DomainError:
    detail = str(exc).lower()
    if "source_connection" in detail or (
        source_connection_id is not None and source_event_id is None
    ):
        return ValidationError(
            code="INVALID_SOURCE_CONNECTION_REFERENCE",
            message=(
                f"{entity_label} references source_connection_id '{source_connection_id}', "
                "which does not exist in connections."
            ),
            remediation_hint="Ensure the referenced connection exists before persisting the order.",
        )
    return invalid_source_event_error(source_event_id=source_event_id, entity_label=entity_label)


async def _upsert_order_with_fk_guard[RecordT, DomainT](
    *,
    session: AsyncSession,
    record_cls: type[RecordT],
    insert_stmt: PgInsert,
    lock_stmt: Select[RecordT],
    validate_fn: Callable[[RecordT], DomainError | None],
    apply_fn: Callable[[RecordT], None],
    mapper: Callable[[RecordT], DomainT],
    entity_label: str,
    entity_id: str,
    external_key: str,
    source_event_id: str | None,
    source_connection_id: str | None = None,
    conflict_code: str,
    race_code: str,
) -> Result[DomainT, DomainError]:
    try:
        async with session.begin_nested(), intercept_db_errors():
            inserted = (await session.scalars(insert_stmt.returning(record_cls))).one_or_none()
    except ForeignKeyViolationError as exc:
        return Result.fail(
            _order_fk_error(
                exc,
                entity_label=entity_label,
                source_event_id=source_event_id,
                source_connection_id=source_connection_id,
            )
        )
    except DuplicateEntityError:
        return Result.fail(
            entity_conflict_error(
                code=conflict_code, entity_label=entity_label, entity_id=entity_id
            )
        )
    if inserted is not None:
        return Result.ok(mapper(inserted))

    existing = (await session.execute(lock_stmt)).scalar_one_or_none()
    if existing is None:
        return Result.fail(
            upsert_race_error(code=race_code, entity_label=entity_label, key_value=external_key)
        )
    err = validate_fn(existing)
    if err is not None:
        return Result.fail(err)

    try:
        async with session.begin_nested(), intercept_db_errors():
            apply_fn(existing)
            await session.flush()
    except ForeignKeyViolationError as exc:
        return Result.fail(
            _order_fk_error(
                exc,
                entity_label=entity_label,
                source_event_id=source_event_id,
                source_connection_id=source_connection_id,
            )
        )
    return Result.ok(mapper(existing))


class SqlAlchemyRawEventAuditRepository(RawEventAuditRepositoryPort):
    """PostgreSQL repository for inbound transactional raw request/response audit records."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return await _fetch_by_pk_mapped(
            self._session, RawEventAuditRecord, event_id, raw_event_audit_to_domain
        )

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        return await _fetch_one_mapped(
            self._session, build_raw_event_by_sha_stmt(payload_sha256), raw_event_audit_to_domain
        )

    async def get_by_dedup_key(
        self,
        *,
        source_system: str,
        event_type: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        return await _fetch_one_mapped(
            self._session,
            build_raw_event_by_dedup_stmt(
                source_system=source_system,
                event_type=event_type,
                external_dedup_key=external_dedup_key,
            ),
            raw_event_audit_to_domain,
        )

    async def get_by_source_and_dedup_key(
        self,
        *,
        source_system: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None:
        clean_src = source_system.strip()
        clean_key = external_dedup_key.strip()
        if not clean_src or not clean_key:
            return None
        stmt = (
            select(RawEventAuditRecord)
            .where(
                RawEventAuditRecord.source_system == clean_src,
                RawEventAuditRecord.external_dedup_key == clean_key,
            )
            .order_by(desc(RawEventAuditRecord.received_at_utc))
            .limit(1)
        )
        return await _fetch_one_mapped(self._session, stmt, raw_event_audit_to_domain)

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        existing = (
            await self._session.execute(build_lock_raw_event_stmt(event.id))
        ).scalar_one_or_none()
        if existing is None:
            record = raw_event_audit_to_record(event)
            try:
                async with self._session.begin_nested(), intercept_db_errors():
                    self._session.add(record)
                    await self._session.flush()
            except DuplicateEntityError:
                return Result.fail(duplicate_raw_event_error(event))
            return Result.ok(raw_event_audit_to_domain(record))

        err = validate_raw_event_update(existing, event)
        if err is not None:
            return Result.fail(err)

        async with intercept_db_errors():
            apply_raw_event_update(existing, event)
            await self._session.flush()
        return Result.ok(raw_event_audit_to_domain(existing))


class SqlAlchemyGlobalEntityMapRepository(GlobalEntityMapRepositoryPort):
    """PostgreSQL repository for the Global Entity Map (GEM) crosswalk table."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def resolve_canonical_id(
        self,
        *,
        entity_type: GemEntityType,
        external_system: str,
        external_id: str,
    ) -> GlobalEntityMapEntry | None:
        return await _fetch_one_mapped(
            self._session,
            build_gem_by_external_stmt(
                entity_type=entity_type,
                external_system=external_system,
                external_id=external_id,
            ),
            gem_entry_to_domain,
        )

    async def resolve_external_id(
        self,
        *,
        entity_type: GemEntityType,
        canonical_id: str,
        external_system: str,
    ) -> GlobalEntityMapEntry | None:
        return await _fetch_one_mapped(
            self._session,
            build_gem_by_canonical_stmt(
                entity_type=entity_type,
                canonical_id=canonical_id,
                external_system=external_system,
            ),
            gem_entry_to_domain,
        )

    async def list_for_canonical(
        self,
        *,
        entity_type: GemEntityType,
        canonical_id: str,
    ) -> Sequence[GlobalEntityMapEntry]:
        return await _fetch_all_mapped(
            self._session,
            build_gem_list_stmt(entity_type=entity_type, canonical_id=canonical_id),
            gem_entry_to_domain,
        )

    async def upsert(
        self, entry: GlobalEntityMapEntry
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        insert_stmt = build_gem_insert_stmt(entry).returning(GlobalEntityMapRecord)
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                inserted = (await self._session.scalars(insert_stmt)).one_or_none()
        except DuplicateEntityError as exc:
            return Result.fail(
                gem_conflict_error(
                    entity_type=entry.entity_type,
                    external_system=entry.external_system,
                    external_id=entry.external_id,
                    constraint_name=exc.constraint_name,
                )
            )
        if inserted is not None:
            return Result.ok(gem_entry_to_domain(inserted))

        stmt = build_lock_gem_stmt(
            entity_type=entry.entity_type,
            canonical_id=entry.canonical_id,
            external_system=entry.external_system,
        )
        existing = (await self._session.execute(stmt)).scalar_one_or_none()
        if existing is None:
            return Result.fail(
                upsert_race_error(
                    code="GEM_UPSERT_RACE", entity_label="GEM", key_value=entry.canonical_id
                )
            )
        err = validate_gem_upsert(existing, entry)
        if err is not None:
            return Result.fail(err)

        async with intercept_db_errors():
            apply_gem_sync_update(existing, entry)
            await self._session.flush()
        return Result.ok(gem_entry_to_domain(existing))

    async def reassign_external_id(
        self,
        *,
        entity_type: GemEntityType,
        canonical_id: str,
        external_system: str,
        new_external_id: str,
        updated_at_utc: datetime,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        stmt = build_lock_gem_stmt(
            entity_type=entity_type,
            canonical_id=canonical_id,
            external_system=external_system,
        )
        existing = (await self._session.execute(stmt)).scalar_one_or_none()
        if existing is None:
            return Result.fail(
                gem_not_found_error(
                    entity_type=entity_type,
                    canonical_id=canonical_id,
                    external_system=external_system,
                )
            )
        reassigned_res = gem_entry_to_domain(existing).with_reassigned_external_id(
            new_external_id=new_external_id,
            updated_at_utc=updated_at_utc,
        )
        if reassigned_res.is_err:
            return reassigned_res
        reassigned = reassigned_res.unwrap()
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                apply_gem_reassignment(existing, reassigned)
                await self._session.flush()
        except DuplicateEntityError as exc:
            return Result.fail(
                gem_conflict_error(
                    entity_type=reassigned.entity_type,
                    external_system=reassigned.external_system,
                    external_id=reassigned.external_id,
                    constraint_name=exc.constraint_name,
                )
            )
        return Result.ok(gem_entry_to_domain(existing))


class SqlAlchemyServiceOrderRepository(ServiceOrderRepositoryPort):
    """PostgreSQL repository for authoritative canonical ServiceOrder records."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, order_id: str) -> ServiceOrder | None:
        return await _fetch_by_pk_mapped(
            self._session, ServiceOrderRecord, order_id, service_order_to_domain
        )

    async def get_by_external_id(self, external_order_id: str) -> ServiceOrder | None:
        return await _fetch_one_mapped(
            self._session,
            build_service_order_by_external_stmt(external_order_id),
            service_order_to_domain,
        )

    async def upsert(self, order: ServiceOrder) -> Result[ServiceOrder, DomainError]:
        return await _upsert_order_with_fk_guard(
            session=self._session,
            record_cls=ServiceOrderRecord,
            insert_stmt=build_service_order_insert_stmt(order),
            lock_stmt=build_lock_service_order_stmt(order.external_order_id),
            validate_fn=lambda existing: validate_service_order_upsert(existing, order),
            apply_fn=lambda existing: apply_service_order_update(existing, order),
            mapper=service_order_to_domain,
            entity_label="ServiceOrder",
            entity_id=order.id,
            external_key=order.external_order_id,
            source_event_id=order.source_event_id,
            source_connection_id=order.source_connection_id,
            conflict_code="SERVICE_ORDER_CONFLICT",
            race_code="SERVICE_ORDER_UPSERT_RACE",
        )


class SqlAlchemyWorkOrderRepository(WorkOrderRepositoryPort):
    """PostgreSQL repository for authoritative canonical WorkOrder records."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, work_order_id: str) -> WorkOrder | None:
        return await _fetch_by_pk_mapped(
            self._session, WorkOrderRecord, work_order_id, work_order_to_domain
        )

    async def get_by_external_id(self, external_work_order_id: str) -> WorkOrder | None:
        return await _fetch_one_mapped(
            self._session,
            build_work_order_by_external_stmt(external_work_order_id),
            work_order_to_domain,
        )

    async def upsert(self, order: WorkOrder) -> Result[WorkOrder, DomainError]:
        return await _upsert_order_with_fk_guard(
            session=self._session,
            record_cls=WorkOrderRecord,
            insert_stmt=build_work_order_insert_stmt(order),
            lock_stmt=build_lock_work_order_stmt(order.external_work_order_id),
            validate_fn=lambda existing: validate_work_order_upsert(existing, order),
            apply_fn=lambda existing: apply_work_order_update(existing, order),
            mapper=work_order_to_domain,
            entity_label="WorkOrder",
            entity_id=order.id,
            external_key=order.external_work_order_id,
            source_event_id=order.source_event_id,
            source_connection_id=order.source_connection_id,
            conflict_code="WORK_ORDER_CONFLICT",
            race_code="WORK_ORDER_UPSERT_RACE",
        )


class SqlAlchemyDeliveryLedgerRepository(DeliveryLedgerRepositoryPort):
    """PostgreSQL Two-Phase Outbound Delivery Ledger repository with atomic unique-key claims."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        return await _fetch_by_pk_mapped(
            self._session,
            DeliveryLedgerRecord,
            delivery_id,
            delivery_ledger_to_domain,
        )

    async def get_by_idempotency_key(self, idempotency_key: str) -> DeliveryLedgerEntry | None:
        return await _fetch_one_mapped(
            self._session,
            build_delivery_by_key_stmt(idempotency_key),
            delivery_ledger_to_domain,
        )

    async def list_by_source_ref(
        self,
        *,
        source_ref_type: DeliverySourceRefType,
        source_ref_id: str,
        limit: int = 500,
    ) -> Sequence[DeliveryLedgerEntry]:
        return await _fetch_all_mapped(
            self._session,
            build_delivery_by_source_ref_stmt(
                source_ref_type=source_ref_type,
                source_ref_id=source_ref_id,
                limit=limit,
            ),
            delivery_ledger_to_domain,
        )

    async def claim_in_flight(
        self,
        entry: DeliveryLedgerEntry,
        *,
        now_utc: datetime | None = None,
    ) -> Result[DeliveryClaimResult, DomainError]:
        ts_res = validate_delivery_claim_input(entry, now_utc=now_utc)
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        current_utc = ts_res.unwrap()

        insert_stmt = build_delivery_insert_stmt(entry).returning(DeliveryLedgerRecord)
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                inserted = (await self._session.scalars(insert_stmt)).one_or_none()
        except DuplicateEntityError:
            return Result.fail(
                entity_conflict_error(
                    code="DELIVERY_LEDGER_CONFLICT",
                    entity_label="DeliveryLedgerEntry",
                    entity_id=entry.id,
                )
            )
        if inserted is not None:
            return Result.ok(
                DeliveryClaimResult(
                    entry=delivery_ledger_to_domain(inserted),
                    outcome=DeliveryClaimOutcome.CLAIMED_NEW,
                )
            )

        existing = (
            await self._session.execute(build_lock_delivery_by_key_stmt(entry.idempotency_key))
        ).scalar_one_or_none()
        if existing is None:
            return Result.fail(
                upsert_race_error(
                    code="DELIVERY_CLAIM_RACE",
                    entity_label="DeliveryLedgerEntry",
                    key_value=entry.idempotency_key,
                )
            )
        eval_res = evaluate_existing_delivery_claim(existing, entry, current_utc=current_utc)
        if eval_res.is_err:
            return eval_res
        claim_result = eval_res.unwrap()
        if claim_result.outcome is not DeliveryClaimOutcome.RECLAIMED_AFTER_FAILURE:
            return Result.ok(claim_result)

        async with intercept_db_errors():
            apply_delivery_reclaim_update(existing, claim_result.entry)
            await self._session.flush()
        return Result.ok(
            DeliveryClaimResult(
                entry=delivery_ledger_to_domain(existing),
                outcome=DeliveryClaimOutcome.RECLAIMED_AFTER_FAILURE,
            )
        )

    async def update_final(
        self, entry: DeliveryLedgerEntry
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        input_err = validate_delivery_final_input(entry)
        if input_err is not None:
            return Result.fail(input_err)
        existing = (
            await self._session.execute(build_lock_delivery_by_id_stmt(entry.id))
        ).scalar_one_or_none()
        if existing is None:
            return Result.fail(delivery_not_found_error(entry.id))
        err = validate_delivery_final_update(existing, entry)
        if err is not None:
            return Result.fail(err)

        async with intercept_db_errors():
            apply_delivery_final_update(existing, entry)
            await self._session.flush()
        return Result.ok(delivery_ledger_to_domain(existing))
