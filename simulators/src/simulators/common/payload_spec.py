"""Deterministic meter fleet, timezone-derived DST, and AMI payload generation specs."""

from __future__ import annotations

import math
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from canonical import HesVendor, MeterAsset, MeterStatus


def _require_non_bool_int(name: str, value: int, *, min_value: int) -> None:
    if isinstance(value, bool) or value < min_value:
        raise ValueError(f"{name} must be an integer >= {min_value}, got {value!r}")


@dataclass(frozen=True)
class DstTransitionDates:
    """Naive local wall-clock starts & durations of a timezone's Spring-Forward gap & Fall-Back fold."""

    spring_forward_gap_local: datetime | None
    fall_back_ambiguous_local: datetime | None
    spring_forward_gap_minutes: int = 0
    fall_back_ambiguous_minutes: int = 0


def _bisect_transition_utc(tz: ZoneInfo, lo_utc: datetime, hi_utc: datetime) -> datetime:
    """Locate the exact UTC minute when ``tz`` offset changes inside ``(lo_utc, hi_utc]``."""
    lo_off = lo_utc.astimezone(tz).utcoffset()
    while (hi_utc - lo_utc) > timedelta(minutes=1):
        mid = lo_utc + (hi_utc - lo_utc) // 2
        if mid.astimezone(tz).utcoffset() == lo_off:
            lo_utc = mid
        else:
            hi_utc = mid
    return hi_utc


def find_dst_transition_local_times(
    iana_timezone: str,
    *,
    year: int = 2026,
) -> DstTransitionDates:
    """Derive exact Spring-Forward gap & Fall-Back fold local wall-clock starts and durations."""
    try:
        tz = ZoneInfo(iana_timezone)
    except ZoneInfoNotFoundError as exc:
        raise ValueError(f"Unknown IANA timezone '{iana_timezone}'") from exc

    spring_gap: datetime | None = None
    spring_mins = 0
    fall_ambig: datetime | None = None
    fall_mins = 0
    cursor_utc = datetime(year, 1, 1, 0, 0, tzinfo=UTC)
    end_utc = datetime(year + 1, 1, 1, 0, 0, tzinfo=UTC)
    prev_offset = cursor_utc.astimezone(tz).utcoffset()

    step = timedelta(hours=1)
    while cursor_utc < end_utc:
        next_utc = cursor_utc + step
        curr_offset = next_utc.astimezone(tz).utcoffset()
        if prev_offset is not None and curr_offset is not None and curr_offset != prev_offset:
            trans_utc = _bisect_transition_utc(tz, cursor_utc, next_utc)
            delta = curr_offset - prev_offset
            delta_mins = max(1, abs(int(delta.total_seconds() // 60)))
            if delta > timedelta(0) and spring_gap is None:
                # Exact first nonexistent local minute: (trans_utc + prev_offset)
                spring_gap = (trans_utc + prev_offset).replace(tzinfo=None)
                spring_mins = delta_mins
            elif delta < timedelta(0) and fall_ambig is None:
                # Exact first repeated local minute: trans_utc in post-fallback offset
                fall_ambig = trans_utc.astimezone(tz).replace(tzinfo=None)
                fall_mins = delta_mins
        prev_offset = curr_offset
        cursor_utc = next_utc
        if spring_gap is not None and fall_ambig is not None:
            break

    return DstTransitionDates(
        spring_forward_gap_local=spring_gap,
        fall_back_ambiguous_local=fall_ambig,
        spring_forward_gap_minutes=spring_mins,
        fall_back_ambiguous_minutes=fall_mins,
    )


@dataclass(frozen=True)
class ErrorInjectionProfile:
    """Declarative count of intentional AMI/VEE edge cases to inject into generated vendor files."""

    corrupt_rows: int = 0
    unknown_meter_rows: int = 0
    negative_non_solar_rows: int = 0
    impossible_dst_rows: int = 0
    ambiguous_dst_rows: int = 0
    register_rollover_pairs: int = 0

    def __post_init__(self) -> None:
        for field_name, val in (
            ("corrupt_rows", self.corrupt_rows),
            ("unknown_meter_rows", self.unknown_meter_rows),
            ("negative_non_solar_rows", self.negative_non_solar_rows),
            ("impossible_dst_rows", self.impossible_dst_rows),
            ("ambiguous_dst_rows", self.ambiguous_dst_rows),
            ("register_rollover_pairs", self.register_rollover_pairs),
        ):
            _require_non_bool_int(field_name, val, min_value=0)

    @property
    def total_injected_quarantine_rows(self) -> int:
        return (
            self.corrupt_rows
            + self.unknown_meter_rows
            + self.negative_non_solar_rows
            + self.impossible_dst_rows
            + self.ambiguous_dst_rows
        )


@dataclass(frozen=True)
class MeterFleetSpec:
    """Deterministic generator specification for a synthetic utility meter asset fleet."""

    meter_count: int = 100
    hes_vendor: HesVendor = HesVendor.LANDIS_GYR
    hes_endpoint_key: str = "hes-east-01"
    iana_timezone: str = "America/Chicago"
    feeder_count: int = 10
    transformers_per_feeder: int = 5
    solar_ratio: float = 0.1
    serial_prefix: str = "MTR"
    effective_from_utc: datetime = datetime(2025, 1, 1, 0, 0, tzinfo=UTC)

    def __post_init__(self) -> None:
        _require_non_bool_int("meter_count", self.meter_count, min_value=1)
        _require_non_bool_int("feeder_count", self.feeder_count, min_value=1)
        _require_non_bool_int("transformers_per_feeder", self.transformers_per_feeder, min_value=1)
        if (
            isinstance(self.solar_ratio, bool)
            or not math.isfinite(self.solar_ratio)
            or not (0.0 <= self.solar_ratio <= 1.0)
        ):
            raise ValueError(f"solar_ratio must be finite in [0.0, 1.0], got {self.solar_ratio!r}")


@dataclass(frozen=True)
class IntervalGenerationSpec:
    """Deterministic specification for streaming vendor AMI interval exports."""

    meter_serials: tuple[str, ...]
    start_utc: datetime
    intervals_per_meter: int = 96
    interval_minutes: int = 15
    iana_timezone: str = "America/Chicago"
    base_kwh: Decimal = Decimal("1.250")
    include_solar_export: bool = False
    solar_meter_serials: frozenset[str] = frozenset()
    error_injection: ErrorInjectionProfile = ErrorInjectionProfile()

    def __post_init__(self) -> None:
        if not self.meter_serials:
            raise ValueError("meter_serials must be non-empty")
        if self.start_utc.tzinfo is None or self.start_utc.utcoffset() is None:
            raise ValueError("start_utc must be timezone-aware UTC")
        _require_non_bool_int("intervals_per_meter", self.intervals_per_meter, min_value=1)
        if isinstance(self.interval_minutes, bool) or self.interval_minutes not in (5, 15, 30, 60):
            raise ValueError(
                f"interval_minutes must be one of (5, 15, 30, 60), got {self.interval_minutes!r}"
            )
        if not self.base_kwh.is_finite():
            raise ValueError(f"base_kwh must be finite, got {self.base_kwh!r}")


def resolve_dst_injection_times(spec: IntervalGenerationSpec) -> DstTransitionDates:
    """Resolve timezone-specific DST gap/fold local times, rejecting non-DST zones if requested."""
    inj = spec.error_injection
    if inj.impossible_dst_rows == 0 and inj.ambiguous_dst_rows == 0:
        return DstTransitionDates(None, None)
    transitions = find_dst_transition_local_times(
        spec.iana_timezone,
        year=spec.start_utc.astimezone(UTC).year,
    )
    if inj.impossible_dst_rows > 0 and transitions.spring_forward_gap_local is None:
        raise ValueError(
            f"Timezone '{spec.iana_timezone}' has no Spring-Forward DST transition in "
            f"{spec.start_utc.astimezone(UTC).year}; cannot inject impossible_dst_rows."
        )
    if inj.ambiguous_dst_rows > 0 and transitions.fall_back_ambiguous_local is None:
        raise ValueError(
            f"Timezone '{spec.iana_timezone}' has no Fall-Back DST transition in "
            f"{spec.start_utc.astimezone(UTC).year}; cannot inject ambiguous_dst_rows."
        )
    return transitions


def build_meter_fleet(spec: MeterFleetSpec) -> tuple[MeterAsset, ...]:
    """Build deterministic SCD-2 MeterAsset records with exact solar ratio distribution."""
    target_solar = round(spec.meter_count * spec.solar_ratio)
    assets: list[MeterAsset] = []
    for idx in range(spec.meter_count):
        feeder_idx = idx % spec.feeder_count
        xfmr_idx = (idx // spec.feeder_count) % spec.transformers_per_feeder
        serial = f"{spec.serial_prefix}-{spec.hes_vendor.value.upper()[:3]}-{idx + 1:07d}"
        # Bresenham-exact uniform distribution matching target_solar / meter_count
        is_solar = ((idx + 1) * target_solar) // spec.meter_count > (
            idx * target_solar
        ) // spec.meter_count
        res = MeterAsset.create(
            meter_serial=serial,
            hes_vendor=spec.hes_vendor.value,
            hes_endpoint_key=spec.hes_endpoint_key,
            hes_device_id=f"DEV-{idx + 1:07d}",
            iana_timezone=spec.iana_timezone,
            effective_from_utc=spec.effective_from_utc,
            service_point_id=f"SP-{idx + 1:07d}",
            premise_id=f"PREM-{idx + 1:07d}",
            sap_equipment_id=f"EQ-{idx + 1:07d}",
            transformer_id=f"XFMR-{feeder_idx + 1:03d}-{xfmr_idx + 1:03d}",
            feeder_id=f"FDR-{feeder_idx + 1:03d}",
            multiplier=Decimal("1"),
            register_digits=5,
            is_solar_bidirectional=is_solar,
            status=MeterStatus.ACTIVE,
        )
        assets.append(res.unwrap())
    return tuple(assets)


def iter_utc_interval_timestamps(
    *,
    start_utc: datetime,
    count: int,
    interval_minutes: int,
) -> Iterator[datetime]:
    """Yield exact monotonically increasing UTC interval end timestamps."""
    step = timedelta(minutes=interval_minutes)
    current = start_utc.astimezone(UTC)
    for _ in range(count):
        yield current
        current = current + step


def iter_local_dst_day_timestamps(
    *,
    year: int,
    month: int,
    day: int,
    iana_timezone: str,
    interval_minutes: int = 15,
) -> tuple[datetime, ...]:
    """Return every valid offset-aware local interval on a civil date (92 on 23h, 100 on 25h)."""
    _require_non_bool_int("interval_minutes", interval_minutes, min_value=1)
    tz = ZoneInfo(iana_timezone)
    day_start_local = datetime(year, month, day, 0, 0, tzinfo=tz)
    next_day_local = datetime(year, month, day, 0, 0, tzinfo=tz) + timedelta(days=1)
    next_day_start_local = datetime(
        next_day_local.year,
        next_day_local.month,
        next_day_local.day,
        0,
        0,
        tzinfo=tz,
    )
    cursor_utc = day_start_local.astimezone(UTC)
    end_utc = next_day_start_local.astimezone(UTC)
    step = timedelta(minutes=interval_minutes)
    points: list[datetime] = []
    while cursor_utc < end_utc:
        points.append(cursor_utc.astimezone(tz))
        cursor_utc += step
    return tuple(points)


def deterministic_kwh(base_kwh: Decimal, meter_index: int, interval_index: int) -> Decimal:
    """Compute a realistic deterministic diurnal load curve reading (kWh)."""
    diurnal_bump = Decimal((meter_index + interval_index) % 12) * Decimal("0.125")
    return (base_kwh + diurnal_bump).quantize(Decimal("0.001"))
