"""ServiceOrder entity record ingestor writing normalized rows into service_orders."""

from __future__ import annotations

from datetime import datetime

from energy_canonical import (
    CanonicalSyncEntityType,
    ServiceOrder,
    ServiceOrderRepositoryPort,
    ServiceOrderStatus,
    ServiceOrderType,
)
from energy_workflows.activities.ingestors.base import (
    EntityRecordIngestorPort,
    first_non_empty_str,
    parse_optional_datetime_result,
    parse_strenum_result,
    str_or_none,
)
from seedwork import DomainError, JsonDict, Result, ValidationError

_ORDER_TYPE_ALIASES: dict[str, ServiceOrderType] = {
    "CONNECT": ServiceOrderType.REMOTE_CONNECT,
    "DISCONNECT": ServiceOrderType.REMOTE_DISCONNECT,
    "METER_EXCHANGE": ServiceOrderType.METER_SWAP,
}
_ORDER_STATUS_ALIASES: dict[str, ServiceOrderStatus] = {
    "SCHEDULED": ServiceOrderStatus.VALIDATED,
}


class ServiceOrderRecordIngestor(EntityRecordIngestorPort):
    """Normalizes incoming CIS/ERP service order payloads and upserts service_orders."""

    def __init__(self, service_order_repo: ServiceOrderRepositoryPort) -> None:
        self._service_orders = service_order_repo

    @property
    def entity_type(self) -> CanonicalSyncEntityType:
        return CanonicalSyncEntityType.SERVICE_ORDER

    async def ingest_record(
        self,
        *,
        record: JsonDict,
        correlation_id: str,
        now_utc: datetime,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
    ) -> Result[None, DomainError]:
        ext_id = str_or_none(record.get("external_order_id"))
        sp_id = first_non_empty_str(record, "service_point_code", "service_point_id")
        if ext_id is None or sp_id is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_SERVICE_ORDER_KEYS",
                    message="ServiceOrder record requires external_order_id and service_point_id.",
                    remediation_hint="Include external_order_id and service_point_id fields.",
                )
            )
        order_type_res = parse_strenum_result(
            record.get("order_type"),
            ServiceOrderType,
            ServiceOrderType.REMOTE_CONNECT,
            field_name="order_type",
            aliases=_ORDER_TYPE_ALIASES,
        )
        if order_type_res.is_err:
            return Result.fail(order_type_res.unwrap_err())
        status_res = parse_strenum_result(
            record.get("status"),
            ServiceOrderStatus,
            ServiceOrderStatus.RECEIVED,
            field_name="status",
            aliases=_ORDER_STATUS_ALIASES,
        )
        if status_res.is_err:
            return Result.fail(status_res.unwrap_err())
        req_res = parse_optional_datetime_result(
            record.get("requested_at_utc"), field_name="requested_at_utc"
        )
        if req_res.is_err:
            return Result.fail(req_res.unwrap_err())
        upd_res = parse_optional_datetime_result(
            record.get("updated_at_utc"), field_name="updated_at_utc"
        )
        if upd_res.is_err:
            return Result.fail(upd_res.unwrap_err())
        req_at = req_res.unwrap() or now_utc
        upd_at = max(req_at, upd_res.unwrap() or req_at)
        status = status_res.unwrap()
        completed_at = upd_at if status is ServiceOrderStatus.COMPLETED else None
        order_res = ServiceOrder.create(
            external_order_id=ext_id,
            service_point_id=sp_id,
            order_type=order_type_res.unwrap(),
            status=status,
            requested_at_utc=req_at,
            updated_at_utc=upd_at,
            completed_at_utc=completed_at,
            meter_serial=str_or_none(record.get("meter_serial")),
            premise_id=first_non_empty_str(record, "premise_code", "premise_id"),
            correlation_id=correlation_id,
            source_connection_id=source_connection_id,
            source_event_id=source_event_id,
            payload=record,
        )
        if order_res.is_err:
            return Result.fail(order_res.unwrap_err())
        save_so = await self._service_orders.upsert(order_res.unwrap())
        if save_so.is_err:
            return Result.fail(save_so.unwrap_err())
        return Result.ok(None)


__all__ = ["ServiceOrderRecordIngestor"]
