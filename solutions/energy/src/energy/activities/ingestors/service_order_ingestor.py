"""ServiceOrder entity record ingestor writing normalized rows into service_orders."""

from __future__ import annotations

from datetime import datetime

from canonical import (
    CanonicalSyncEntityType,
    ServiceOrder,
    ServiceOrderRepositoryPort,
    ServiceOrderStatus,
    ServiceOrderType,
)
from energy.activities.ingestors.base import (
    EntityRecordIngestorPort,
    parse_datetime,
    str_or_none,
)
from seedwork import DomainError, JsonDict, Result, ValidationError


def _parse_service_order_type(raw: object) -> ServiceOrderType:
    if isinstance(raw, str):
        norm = raw.strip().upper()
        alias_map: dict[str, ServiceOrderType] = {
            "CONNECT": ServiceOrderType.REMOTE_CONNECT,
            "DISCONNECT": ServiceOrderType.REMOTE_DISCONNECT,
            "METER_EXCHANGE": ServiceOrderType.METER_SWAP,
        }
        if norm in alias_map:
            return alias_map[norm]
        for member in ServiceOrderType:
            if member.value == norm:
                return member
    return ServiceOrderType.REMOTE_CONNECT


def _parse_service_order_status(raw: object) -> ServiceOrderStatus:
    if isinstance(raw, str):
        norm = raw.strip().upper()
        if norm == "SCHEDULED":
            return ServiceOrderStatus.VALIDATED
        for member in ServiceOrderStatus:
            if member.value == norm:
                return member
    return ServiceOrderStatus.RECEIVED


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
    ) -> Result[None, DomainError]:
        ext_id = str_or_none(record.get("external_order_id"))
        sp_id = str_or_none(record.get("service_point_id"))
        if ext_id is None or sp_id is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_SERVICE_ORDER_KEYS",
                    message="ServiceOrder record requires external_order_id and service_point_id.",
                    remediation_hint="Include external_order_id and service_point_id fields.",
                )
            )
        req_at = parse_datetime(record.get("requested_at_utc"), now_utc)
        upd_at = max(req_at, parse_datetime(record.get("updated_at_utc"), req_at))
        status = _parse_service_order_status(record.get("status"))
        completed_at = upd_at if status is ServiceOrderStatus.COMPLETED else None
        order_res = ServiceOrder.create(
            external_order_id=ext_id,
            service_point_id=sp_id,
            order_type=_parse_service_order_type(record.get("order_type")),
            status=status,
            requested_at_utc=req_at,
            updated_at_utc=upd_at,
            completed_at_utc=completed_at,
            meter_serial=str_or_none(record.get("meter_serial")),
            premise_id=str_or_none(record.get("premise_id")),
            correlation_id=correlation_id,
            payload=record,
        )
        if order_res.is_err:
            return Result.fail(order_res.unwrap_err())
        save_so = await self._service_orders.upsert(order_res.unwrap())
        if save_so.is_err:
            return Result.fail(save_so.unwrap_err())
        return Result.ok(None)


__all__ = ["ServiceOrderRecordIngestor"]
