"""WorkOrder entity record ingestor writing normalized rows into work_orders."""

from __future__ import annotations

from datetime import datetime

from canonical import (
    CanonicalSyncEntityType,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderRepositoryPort,
    WorkOrderStatus,
)
from energy.activities.ingestors.base import (
    EntityRecordIngestorPort,
    parse_datetime,
    str_or_default,
    str_or_none,
)
from seedwork import DomainError, JsonDict, Result, ValidationError


def _parse_work_order_status(raw: object) -> WorkOrderStatus:
    if isinstance(raw, str):
        norm = raw.strip().upper()
        if norm == "DISPATCHED":
            return WorkOrderStatus.ASSIGNED
        for member in WorkOrderStatus:
            if member.value == norm:
                return member
    return WorkOrderStatus.OPEN


def _parse_work_order_priority(raw: object) -> WorkOrderPriority:
    if isinstance(raw, int) and not isinstance(raw, bool):
        try:
            return WorkOrderPriority(raw)
        except ValueError:
            return WorkOrderPriority.NORMAL
    if isinstance(raw, str) and raw.strip().isdigit():
        try:
            return WorkOrderPriority(int(raw.strip()))
        except ValueError:
            return WorkOrderPriority.NORMAL
    return WorkOrderPriority.NORMAL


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
    ) -> Result[None, DomainError]:
        ext_wo = str_or_none(record.get("external_work_order_id"))
        sp_id = str_or_none(record.get("service_point_id"))
        work_type = str_or_default(record.get("work_type"), "METER_INSPECTION")
        if ext_wo is None or sp_id is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_WORK_ORDER_KEYS",
                    message="WorkOrder record requires external_work_order_id and service_point_id.",
                    remediation_hint="Include external_work_order_id and service_point_id fields.",
                )
            )
        created_at = parse_datetime(record.get("created_at_utc"), now_utc)
        upd_at = max(created_at, parse_datetime(record.get("updated_at_utc"), created_at))
        wo_status = _parse_work_order_status(record.get("status"))
        wo_completed = upd_at if wo_status is WorkOrderStatus.COMPLETED else None
        wo_res = WorkOrder.create(
            external_work_order_id=ext_wo,
            service_point_id=sp_id,
            work_type=work_type,
            status=wo_status,
            priority=_parse_work_order_priority(record.get("priority")),
            created_at_utc=created_at,
            updated_at_utc=upd_at,
            completed_at_utc=wo_completed,
            meter_serial=str_or_none(record.get("meter_serial")),
            premise_id=str_or_none(record.get("premise_id")),
            assigned_crew=str_or_none(record.get("assigned_crew")),
            correlation_id=correlation_id,
            payload=record,
        )
        if wo_res.is_err:
            return Result.fail(wo_res.unwrap_err())
        save_wo = await self._work_orders.upsert(wo_res.unwrap())
        if save_wo.is_err:
            return Result.fail(save_wo.unwrap_err())
        return Result.ok(None)


__all__ = ["WorkOrderRecordIngestor"]
