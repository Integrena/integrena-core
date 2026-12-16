"""WorkOrder entity record ingestor writing normalized rows into work_orders."""

from __future__ import annotations

from datetime import datetime

from energy_canonical import (
    CanonicalSyncEntityType,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderRepositoryPort,
    WorkOrderStatus,
)
from energy_workflows.activities.ingestors.base import (
    EntityRecordIngestorPort,
    first_non_empty_str,
    parse_int_result,
    parse_optional_datetime_result,
    parse_strenum_result,
    str_or_default,
    str_or_none,
)
from seedwork import DomainError, JsonDict, Result, ValidationError

_WORK_ORDER_STATUS_ALIASES: dict[str, WorkOrderStatus] = {
    "DISPATCHED": WorkOrderStatus.ASSIGNED,
}


def _parse_work_order_priority_result(raw: object) -> Result[WorkOrderPriority, ValidationError]:
    int_res = parse_int_result(raw, int(WorkOrderPriority.NORMAL), field_name="priority")
    if int_res.is_err:
        return Result.fail(int_res.unwrap_err())
    try:
        return Result.ok(WorkOrderPriority(int_res.unwrap()))
    except ValueError:
        allowed = ", ".join(str(int(m)) for m in WorkOrderPriority)
        return Result.fail(
            ValidationError(
                code="INVALID_WORK_ORDER_PRIORITY",
                message=f"Unsupported work order priority '{int_res.unwrap()}'. Expected one of: {allowed}.",
                remediation_hint=f"Normalize priority to one of: {allowed}.",
            )
        )


class WorkOrderRecordIngestor(EntityRecordIngestorPort):
    """Normalizes incoming ERP/WMS field work order payloads and upserts work_orders."""

    def __init__(self, work_order_repo: WorkOrderRepositoryPort) -> None:
        self._work_orders = work_order_repo

    @property
    def entity_type(self) -> CanonicalSyncEntityType:
        return CanonicalSyncEntityType.WORK_ORDER

    async def ingest_record(
        self,
        *,
        record: JsonDict,
        correlation_id: str,
        now_utc: datetime,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
    ) -> Result[None, DomainError]:
        ext_wo = str_or_none(record.get("external_work_order_id"))
        sp_id = first_non_empty_str(record, "service_point_code", "service_point_id")
        work_type = str_or_default(record.get("work_type"), "METER_INSPECTION")
        if ext_wo is None or sp_id is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_WORK_ORDER_KEYS",
                    message="WorkOrder record requires external_work_order_id and service_point_id.",
                    remediation_hint="Include external_work_order_id and service_point_id fields.",
                )
            )
        status_res = parse_strenum_result(
            record.get("status"),
            WorkOrderStatus,
            WorkOrderStatus.OPEN,
            field_name="status",
            aliases=_WORK_ORDER_STATUS_ALIASES,
        )
        if status_res.is_err:
            return Result.fail(status_res.unwrap_err())
        priority_res = _parse_work_order_priority_result(record.get("priority"))
        if priority_res.is_err:
            return Result.fail(priority_res.unwrap_err())
        created_res = parse_optional_datetime_result(
            record.get("created_at_utc"), field_name="created_at_utc"
        )
        if created_res.is_err:
            return Result.fail(created_res.unwrap_err())
        upd_res = parse_optional_datetime_result(
            record.get("updated_at_utc"), field_name="updated_at_utc"
        )
        if upd_res.is_err:
            return Result.fail(upd_res.unwrap_err())
        created_at = created_res.unwrap() or now_utc
        upd_at = max(created_at, upd_res.unwrap() or created_at)
        wo_status = status_res.unwrap()
        wo_completed = upd_at if wo_status is WorkOrderStatus.COMPLETED else None
        wo_res = WorkOrder.create(
            external_work_order_id=ext_wo,
            service_point_id=sp_id,
            work_type=work_type,
            status=wo_status,
            priority=priority_res.unwrap(),
            created_at_utc=created_at,
            updated_at_utc=upd_at,
            completed_at_utc=wo_completed,
            meter_serial=str_or_none(record.get("meter_serial")),
            premise_id=first_non_empty_str(record, "premise_code", "premise_id"),
            assigned_crew=str_or_none(record.get("assigned_crew")),
            correlation_id=correlation_id,
            source_connection_id=source_connection_id,
            source_event_id=source_event_id,
            payload=record,
        )
        if wo_res.is_err:
            return Result.fail(wo_res.unwrap_err())
        save_wo = await self._work_orders.upsert(wo_res.unwrap())
        if save_wo.is_err:
            return Result.fail(save_wo.unwrap_err())
        return Result.ok(None)


__all__ = ["WorkOrderRecordIngestor"]
