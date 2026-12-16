"""IEC 62056-61 (OBIS) + IEC 61968-9 canonical meter reading domain model."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from energy_canonical import (
    ProfileType,
    QualityFlag,
    ReadingKind,
)
from seedwork import DomainError, Result, ValidationError


@dataclass(frozen=True)
class CanonicalMeterReading:
    """Canonical reading preserving dual capture/measurement timestamps, OBIS, and revision."""

    meter_serial: str
    service_point_id: str | None
    profile_type: ProfileType
    obis_code: str
    reading_kind: ReadingKind
    tariff_tier: int
    captured_at_utc: datetime
    measured_at_utc: datetime
    interval_start_utc: datetime | None
    local_timestamp: str
    is_dst_transition: bool
    value: Decimal
    unit: str
    revision: int
    status_word: int
    reading_reason: int | None
    data_source: int | None
    quality_flag: QualityFlag
    source_hes: str
    source_batch_id: str

    @classmethod
    def create(
        cls,
        *,
        meter_serial: str,
        service_point_id: str | None,
        profile_type: ProfileType,
        obis_code: str,
        reading_kind: ReadingKind,
        tariff_tier: int,
        captured_at_utc: datetime,
        measured_at_utc: datetime,
        interval_start_utc: datetime | None,
        local_timestamp: str,
        is_dst_transition: bool,
        value: Decimal,
        unit: str,
        revision: int,
        status_word: int,
        reading_reason: int | None,
        data_source: int | None,
        quality_flag: QualityFlag,
        source_hes: str,
        source_batch_id: str,
    ) -> Result[CanonicalMeterReading, DomainError]:
        if revision < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_REVISION",
                    message=f"Reading revision must be >= 0, got {revision}.",
                    remediation_hint="Inspect HES payload revision field for negative/corrupt values.",
                )
            )
        if captured_at_utc.tzinfo is None or measured_at_utc.tzinfo is None:
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="captured_at_utc and measured_at_utc must be timezone-aware UTC.",
                    remediation_hint="Normalize vendor timestamps to UTC before creating CanonicalMeterReading.",
                )
            )
        return Result.ok(
            cls(
                meter_serial=meter_serial.strip(),
                service_point_id=service_point_id,
                profile_type=profile_type,
                obis_code=obis_code.strip(),
                reading_kind=reading_kind,
                tariff_tier=tariff_tier,
                captured_at_utc=captured_at_utc,
                measured_at_utc=measured_at_utc,
                interval_start_utc=interval_start_utc,
                local_timestamp=local_timestamp,
                is_dst_transition=is_dst_transition,
                value=value,
                unit=unit.strip(),
                revision=revision,
                status_word=status_word,
                reading_reason=reading_reason,
                data_source=data_source,
                quality_flag=quality_flag,
                source_hes=source_hes.strip(),
                source_batch_id=source_batch_id.strip(),
            )
        )
