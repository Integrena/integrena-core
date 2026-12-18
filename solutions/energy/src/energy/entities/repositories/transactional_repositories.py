"""Explicit SQLAlchemy Data Mapper repositories for Energy ServiceOrder & WorkOrder records."""

from __future__ import annotations

from collections.abc import Callable

from sqlalchemy import Select, select
from sqlalchemy.dialects.postgresql import Insert as PgInsert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DuplicateEntityError, ForeignKeyViolationError
from database.interceptors import intercept_db_errors
from energy.entities.models import (
    ALLOWED_SERVICE_ORDER_TRANSITIONS,
    ALLOWED_WORK_ORDER_TRANSITIONS,
    ServiceOrder,
    ServiceOrderRepositoryPort,
    ServiceOrderStatus,
    ServiceOrderType,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderRepositoryPort,
    WorkOrderStatus,
)
from energy.entities.tables import ServiceOrderRecord, WorkOrderRecord
from seedwork import ConflictError, DomainError, Result, TransientError, ValidationError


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


def build_service_order_by_external_stmt(
    external_order_id: str,
) -> Select[ServiceOrderRecord]:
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


def build_work_order_by_external_stmt(
    external_work_order_id: str,
) -> Select[WorkOrderRecord]:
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
