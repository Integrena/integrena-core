"""SCD Type-2 authoritative MeterAsset domain model with grid topology and cross-system IDs."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from canonical.enums import MeterStatus
from canonical.ids import IdPrefix
from seedwork import DomainError, Result, ValidationError, generate_id


@dataclass(frozen=True)
class MeterAsset:
    """SCD Type-2 Authoritative Meter-to-HES Asset Directory, Grid Topology & Crosswalk."""

    id: str
    meter_serial: str
    hes_vendor: str
    hes_endpoint_key: str
    hes_device_id: str
    iana_timezone: str
    effective_from_utc: datetime
    effective_to_utc: datetime | None = None
    is_current: bool = True
    service_point_id: str | None = None
    premise_id: str | None = None
    sap_equipment_id: str | None = None
    transformer_id: str | None = None
    feeder_id: str | None = None
    multiplier: Decimal = Decimal("1")
    register_digits: int = 5
    is_solar_bidirectional: bool = False
    status: MeterStatus = MeterStatus.ACTIVE
    external_ids: Mapping[str, str] = field(default_factory=dict)

    @classmethod
    def create(
        cls,
        *,
        meter_serial: str,
        hes_vendor: str,
        hes_endpoint_key: str,
        hes_device_id: str,
        iana_timezone: str,
        effective_from_utc: datetime,
        service_point_id: str | None = None,
        premise_id: str | None = None,
        sap_equipment_id: str | None = None,
        transformer_id: str | None = None,
        feeder_id: str | None = None,
        multiplier: Decimal = Decimal("1"),
        register_digits: int = 5,
        is_solar_bidirectional: bool = False,
        status: MeterStatus = MeterStatus.ACTIVE,
        external_ids: Mapping[str, str] | None = None,
        asset_id: str | None = None,
    ) -> Result[MeterAsset, DomainError]:
        clean_serial = meter_serial.strip()
        if not clean_serial:
            return Result.fail(
                ValidationError(
                    code="INVALID_METER_SERIAL",
                    message="meter_serial must be non-empty.",
                    remediation_hint="Provide a non-empty meter serial number from CIS/HES.",
                )
            )
        if effective_from_utc.tzinfo is None or effective_from_utc.utcoffset() is None:
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="effective_from_utc must be timezone-aware UTC.",
                    remediation_hint="Attach explicit UTC timezone info before creating MeterAsset.",
                )
            )
        try:
            ZoneInfo(iana_timezone)
        except ZoneInfoNotFoundError:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMEZONE",
                    message=f"Unknown IANA timezone '{iana_timezone}'.",
                    remediation_hint="Use a valid IANA timezone such as 'Asia/Kolkata' or 'America/Chicago'.",
                )
            )
        if multiplier <= Decimal("0"):
            return Result.fail(
                ValidationError(
                    code="INVALID_MULTIPLIER",
                    message=f"CT/PT multiplier must be positive, got {multiplier}.",
                    remediation_hint="Check CT/PT transformer ratio in CIS MeterAsset master data.",
                )
            )
        if register_digits < 4:
            return Result.fail(
                ValidationError(
                    code="INVALID_REGISTER_DIGITS",
                    message=f"register_digits must be >= 4, got {register_digits}.",
                    remediation_hint="Configure 5 or 6 register digits matching the physical meter dial.",
                )
            )
        return Result.ok(
            cls(
                id=asset_id or generate_id(IdPrefix.METER_ASSET),
                meter_serial=clean_serial,
                hes_vendor=hes_vendor.strip(),
                hes_endpoint_key=hes_endpoint_key.strip(),
                hes_device_id=hes_device_id.strip(),
                iana_timezone=iana_timezone,
                effective_from_utc=effective_from_utc,
                effective_to_utc=None,
                is_current=True,
                service_point_id=service_point_id,
                premise_id=premise_id,
                sap_equipment_id=sap_equipment_id,
                transformer_id=transformer_id,
                feeder_id=feeder_id,
                multiplier=multiplier,
                register_digits=register_digits,
                is_solar_bidirectional=is_solar_bidirectional,
                status=status,
                external_ids=dict(external_ids) if external_ids else {},
            )
        )

    def is_effective_at(self, timestamp_utc: datetime) -> bool:
        """Return True when timestamp_utc falls within [effective_from_utc, effective_to_utc)."""
        if timestamp_utc < self.effective_from_utc:
            return False
        return self.effective_to_utc is None or timestamp_utc < self.effective_to_utc

    def close_at(self, effective_to_utc: datetime) -> Result[MeterAsset, DomainError]:
        """Close this SCD Type-2 version at the exact swap/retirement timestamp."""
        if effective_to_utc.tzinfo is None or effective_to_utc.utcoffset() is None:
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="effective_to_utc must be timezone-aware UTC.",
                    remediation_hint="Attach explicit UTC timezone info when closing a MeterAsset.",
                )
            )
        if effective_to_utc <= self.effective_from_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_EFFECTIVE_WINDOW",
                    message="effective_to_utc must be strictly after effective_from_utc.",
                    remediation_hint="Verify meter swap timestamp ordering against existing SCD-2 window.",
                )
            )
        return Result.ok(replace(self, effective_to_utc=effective_to_utc, is_current=False))
