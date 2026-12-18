"""Pure Energy transactional order domain models: ServiceOrder and WorkOrder."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime

from energy.entities.models.enums import (
    ServiceOrderStatus,
    ServiceOrderType,
    WorkOrderPriority,
    WorkOrderStatus,
)
from energy.entities.models.ids import EnergyIdPrefix
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    Result,
    ValidationError,
    generate_id,
    require_aware_utc,
)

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
        ts_err = require_aware_utc(requested_at_utc, "requested_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_req = requested_at_utc.astimezone(UTC)

        if scheduled_at_utc is not None:
            sched_err = require_aware_utc(scheduled_at_utc, "scheduled_at_utc")
            if sched_err is not None:
                return Result.fail(sched_err)

        utc_comp: datetime | None = None
        if completed_at_utc is not None:
            comp_err = require_aware_utc(completed_at_utc, "completed_at_utc")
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
            upd_err = require_aware_utc(updated_at_utc, "updated_at_utc")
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
                id=service_order_id or generate_id(EnergyIdPrefix.SERVICE_ORDER),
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
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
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
        ts_err = require_aware_utc(completed_at_utc, "completed_at_utc")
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
        ts_err = require_aware_utc(created_at_utc, "created_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_created = created_at_utc.astimezone(UTC)

        utc_comp: datetime | None = None
        if completed_at_utc is not None:
            comp_err = require_aware_utc(completed_at_utc, "completed_at_utc")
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
            upd_err = require_aware_utc(updated_at_utc, "updated_at_utc")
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
                id=work_order_id or generate_id(EnergyIdPrefix.WORK_ORDER),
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
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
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
        ts_err = require_aware_utc(completed_at_utc, "completed_at_utc")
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
