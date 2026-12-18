"""Pure IEC 61968 CIM ServicePoint (Physical Delivery Point) domain model."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from energy.entities.models.enums import CommodityType, ServicePointLifecycleStatus
from energy.entities.models.ids import EnergyIdPrefix
from seedwork import DomainError, Result, ValidationError, generate_id
from seedwork.validation import normalize_optional_utc


def _clean(value: str | None) -> str | None:
    return value.strip() if value and value.strip() else None


@dataclass(frozen=True)
class ServicePoint:
    """Authoritative utility service / meter-socket delivery point keyed by ``service_point_code``.

    References its Premise and Consumer by business keys (``premise_code``,
    ``account_number``) without database FKs, because upstream entities sync
    independently and out of order.
    """

    id: str
    service_point_code: str
    premise_code: str | None = None
    account_number: str | None = None
    commodity_type: CommodityType = CommodityType.ELECTRIC
    voltage_level: str | None = None
    service_class: str | None = None
    lifecycle_status: ServicePointLifecycleStatus = ServicePointLifecycleStatus.ENERGIZED
    source_connection_id: str | None = None
    source_event_id: str | None = None
    updated_at_utc: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        service_point_code: str,
        premise_code: str | None = None,
        account_number: str | None = None,
        commodity_type: CommodityType = CommodityType.ELECTRIC,
        voltage_level: str | None = None,
        service_class: str | None = None,
        lifecycle_status: ServicePointLifecycleStatus = ServicePointLifecycleStatus.ENERGIZED,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
        updated_at_utc: datetime | None = None,
        service_point_id: str | None = None,
    ) -> Result[ServicePoint, DomainError]:
        clean_code = service_point_code.strip()
        if not clean_code:
            return Result.fail(
                ValidationError(
                    code="INVALID_SERVICE_POINT_CODE",
                    message="service_point_code must be non-empty.",
                    remediation_hint="Provide a non-blank service point identifier from CIS.",
                )
            )
        upd_res = normalize_optional_utc(updated_at_utc, field_name="updated_at_utc")
        if upd_res.is_err:
            return Result.fail(upd_res.unwrap_err())
        return Result.ok(
            cls(
                id=_clean(service_point_id) or generate_id(EnergyIdPrefix.SERVICE_POINT),
                service_point_code=clean_code,
                premise_code=_clean(premise_code),
                account_number=_clean(account_number),
                commodity_type=commodity_type,
                voltage_level=_clean(voltage_level),
                service_class=_clean(service_class),
                lifecycle_status=lifecycle_status,
                source_connection_id=_clean(source_connection_id),
                source_event_id=_clean(source_event_id),
                updated_at_utc=upd_res.unwrap(),
            )
        )
