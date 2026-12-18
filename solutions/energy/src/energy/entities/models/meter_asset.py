"""Pure SCD Type-2 MeterAsset domain model and AMI/Outage read-projection snapshots."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from energy.entities.models.enums import MeterLifecycleStatus
from energy.entities.models.ids import EnergyIdPrefix
from seedwork import DomainError, Result, ValidationError, generate_id


@dataclass(frozen=True)
class MeterAsset:
    """Pure SCD Type-2 authoritative meter hardware & metering specification.

    HES routing lives in ``MeterHesBinding``, GIS feeder/transformer topology lives in
    ``GridTopology``, and cross-system external IDs live exclusively in ``GlobalEntityMapEntry``.
    """

    id: str
    meter_serial: str
    iana_timezone: str
    effective_from_utc: datetime
    effective_to_utc: datetime | None = None
    is_current: bool = True
    service_point_code: str | None = None
    manufacturer: str | None = None
    model_code: str | None = None
    multiplier: Decimal = Decimal("1")
    register_digits: int = 5
    is_solar_bidirectional: bool = False
    has_disconnect_relay: bool = True
    lifecycle_status: MeterLifecycleStatus = MeterLifecycleStatus.ENERGIZED
    source_connection_id: str | None = None
    source_event_id: str | None = None
    updated_at_utc: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        meter_serial: str,
        iana_timezone: str,
        effective_from_utc: datetime,
        service_point_code: str | None = None,
        manufacturer: str | None = None,
        model_code: str | None = None,
        multiplier: Decimal = Decimal("1"),
        register_digits: int = 5,
        is_solar_bidirectional: bool = False,
        has_disconnect_relay: bool = True,
        lifecycle_status: MeterLifecycleStatus = MeterLifecycleStatus.ENERGIZED,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
        updated_at_utc: datetime | None = None,
        asset_id: str | None = None,
    ) -> Result[MeterAsset, DomainError]:
        clean_serial = meter_serial.strip()
        if not clean_serial:
            return Result.fail(
                ValidationError(
                    code="INVALID_METER_SERIAL",
                    message="meter_serial must be non-empty.",
                    remediation_hint="Provide a non-empty meter serial number from CIS/ERP.",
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
        clean_tz = iana_timezone.strip()
        if not clean_tz:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMEZONE",
                    message="iana_timezone must be non-empty.",
                    remediation_hint="Use a valid IANA timezone such as 'America/New_York' or 'America/Chicago'.",
                )
            )
        try:
            ZoneInfo(clean_tz)
        except (ZoneInfoNotFoundError, ValueError):
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMEZONE",
                    message=f"Unknown IANA timezone '{iana_timezone}'.",
                    remediation_hint="Use a valid IANA timezone such as 'America/New_York' or 'America/Chicago'.",
                )
            )
        if not multiplier.is_finite() or multiplier <= Decimal("0"):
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
        clean_id = asset_id.strip() if asset_id and asset_id.strip() else None
        utc_updated: datetime | None = None
        if updated_at_utc is not None:
            if updated_at_utc.tzinfo is None or updated_at_utc.utcoffset() is None:
                return Result.fail(
                    ValidationError(
                        code="NAIVE_TIMESTAMP",
                        message="updated_at_utc must be timezone-aware UTC.",
                        remediation_hint="Attach explicit UTC timezone info on canonical timestamps.",
                    )
                )
            utc_updated = updated_at_utc.astimezone(UTC)
        return Result.ok(
            cls(
                id=clean_id or generate_id(EnergyIdPrefix.METER_ASSET),
                meter_serial=clean_serial,
                iana_timezone=clean_tz,
                effective_from_utc=effective_from_utc.astimezone(UTC),
                effective_to_utc=None,
                is_current=True,
                service_point_code=(
                    service_point_code.strip()
                    if service_point_code and service_point_code.strip()
                    else None
                ),
                manufacturer=(
                    manufacturer.strip() if manufacturer and manufacturer.strip() else None
                ),
                model_code=model_code.strip() if model_code and model_code.strip() else None,
                multiplier=multiplier,
                register_digits=register_digits,
                is_solar_bidirectional=is_solar_bidirectional,
                has_disconnect_relay=has_disconnect_relay,
                lifecycle_status=lifecycle_status,
                source_connection_id=(
                    source_connection_id.strip()
                    if source_connection_id and source_connection_id.strip()
                    else None
                ),
                source_event_id=(
                    source_event_id.strip() if source_event_id and source_event_id.strip() else None
                ),
                updated_at_utc=utc_updated,
            )
        )

    def has_same_business_state(self, other: MeterAsset) -> bool:
        """Return True when meter_serial and all mutable business attributes match."""
        return (
            self.meter_serial == other.meter_serial
            and self.service_point_code == other.service_point_code
            and self.manufacturer == other.manufacturer
            and self.model_code == other.model_code
            and self.iana_timezone == other.iana_timezone
            and self.multiplier == other.multiplier
            and self.register_digits == other.register_digits
            and self.is_solar_bidirectional == other.is_solar_bidirectional
            and self.has_disconnect_relay == other.has_disconnect_relay
            and self.lifecycle_status is other.lifecycle_status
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
        utc_to = effective_to_utc.astimezone(UTC)
        if utc_to <= self.effective_from_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_EFFECTIVE_WINDOW",
                    message="effective_to_utc must be strictly after effective_from_utc.",
                    remediation_hint="Verify meter swap timestamp ordering against existing SCD-2 window.",
                )
            )
        return Result.ok(replace(self, effective_to_utc=utc_to, is_current=False))


@dataclass(frozen=True)
class MeterAssetVeeSnapshot:
    """Pure SCD-2 read projection for AMI Pre-VEE & Silver Parquet enrichment.

    Projects business codes (``service_point_code``, ``premise_code``) and GIS topology
    (``feeder_id``, ``transformer_id``) without coupling ``solutions/energy/ami`` to ORM tables.
    """

    meter_serial: str
    iana_timezone: str
    effective_from_utc: datetime
    effective_to_utc: datetime | None = None
    service_point_code: str | None = None
    premise_code: str | None = None
    feeder_id: str | None = None
    transformer_id: str | None = None
    multiplier: Decimal = Decimal("1")
    register_digits: int = 5
    is_solar_bidirectional: bool = False

    def __post_init__(self) -> None:
        clean_serial = self.meter_serial.strip()
        clean_tz = self.iana_timezone.strip()
        if not clean_serial:
            raise ValueError("MeterAssetVeeSnapshot.meter_serial must be non-empty.")
        if not clean_tz:
            raise ValueError("MeterAssetVeeSnapshot.iana_timezone must be non-empty.")
        try:
            ZoneInfo(clean_tz)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError(
                f"MeterAssetVeeSnapshot.iana_timezone is unknown: '{self.iana_timezone}'."
            ) from exc
        if self.effective_from_utc.tzinfo is None or self.effective_from_utc.utcoffset() is None:
            raise ValueError("MeterAssetVeeSnapshot.effective_from_utc must be timezone-aware.")
        if self.effective_to_utc is not None:
            if self.effective_to_utc.tzinfo is None or self.effective_to_utc.utcoffset() is None:
                raise ValueError(
                    "MeterAssetVeeSnapshot.effective_to_utc must be timezone-aware when set."
                )
            if self.effective_to_utc.astimezone(UTC) <= self.effective_from_utc.astimezone(UTC):
                raise ValueError(
                    "MeterAssetVeeSnapshot.effective_to_utc must be strictly after effective_from_utc."
                )
        if not self.multiplier.is_finite() or self.multiplier <= Decimal("0"):
            raise ValueError("MeterAssetVeeSnapshot.multiplier must be finite and positive.")
        if self.register_digits < 4:
            raise ValueError("MeterAssetVeeSnapshot.register_digits must be >= 4.")
        object.__setattr__(self, "meter_serial", clean_serial)
        object.__setattr__(self, "iana_timezone", clean_tz)
        object.__setattr__(self, "effective_from_utc", self.effective_from_utc.astimezone(UTC))
        if self.effective_to_utc is not None:
            object.__setattr__(self, "effective_to_utc", self.effective_to_utc.astimezone(UTC))


@dataclass(frozen=True)
class MeterTopologySnapshot:
    """Single-round-trip topology projection for high-volume outage burst processing."""

    meter_serial: str
    service_point_code: str | None = None
    feeder_id: str | None = None
    transformer_id: str | None = None
