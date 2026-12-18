"""Deterministic streaming CMEP CSV generator for Landis+Gyr Gridstream HES."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, timedelta
from decimal import Decimal

from energy.entities.models import ProfileType
from simulators.common.payload_spec import (
    IntervalGenerationSpec,
    deterministic_kwh,
    iter_utc_interval_timestamps,
    resolve_dst_injection_times,
)

_CMEP_HEADER = (
    "meter_serial,service_point_id,reading_timestamp,interval_minutes,"
    "kwh_delivered,kwh_received,voltage_avg,quality_flag,unit,profile_type\n"
)
_FORBIDDEN_CSV_CHARS = frozenset({",", '"', "\r", "\n"})


def _validate_csv_serial(serial: str) -> str:
    if not serial or any(ch in _FORBIDDEN_CSV_CHARS for ch in serial):
        raise ValueError(f"Meter serial contains invalid CSV characters: {serial!r}")
    return serial


def iter_cmep_csv_chunks(
    spec: IntervalGenerationSpec,
    *,
    rows_per_chunk: int = 2_000,
) -> Iterator[bytes]:
    """Stream Landis+Gyr CMEP CSV bytes in bounded O(1) memory chunks.

    Supports deterministic injection of all ``ErrorInjectionProfile`` fields, deriving DST
    Spring-Forward gap and Fall-Back ambiguous timestamps dynamically from ``spec.iana_timezone``.
    """
    if isinstance(rows_per_chunk, bool) or rows_per_chunk < 1:
        raise ValueError(f"rows_per_chunk must be >= 1, got {rows_per_chunk!r}")

    for serial in spec.meter_serials:
        _validate_csv_serial(serial)

    inj = spec.error_injection
    non_solar_pair = next(
        ((idx, s) for idx, s in enumerate(spec.meter_serials) if s not in spec.solar_meter_serials),
        None,
    )
    if inj.negative_non_solar_rows > 0 and non_solar_pair is None:
        raise ValueError(
            "Cannot inject negative_non_solar_rows when every meter in meter_serials is marked solar."
        )
    target_idx, target_serial = (
        non_solar_pair if non_solar_pair is not None else (0, spec.meter_serials[0])
    )
    target_sp_id = f"SP-SIM-{target_idx + 1:07d}"

    dst_dates = resolve_dst_injection_times(spec)
    buf: list[str] = [_CMEP_HEADER]
    row_counter = 0

    def _flush_if_ready() -> Iterator[bytes]:
        nonlocal buf, row_counter
        if row_counter >= rows_per_chunk:
            yield "".join(buf).encode("utf-8")
            buf = []
            row_counter = 0

    timestamps = tuple(
        iter_utc_interval_timestamps(
            start_utc=spec.start_utc,
            count=spec.intervals_per_meter,
            interval_minutes=spec.interval_minutes,
        )
    )
    interval_prof = ProfileType.INTERVAL_LOAD.value
    daily_prof = ProfileType.DAILY_BILLING.value

    for m_idx, serial in enumerate(spec.meter_serials):
        is_solar = serial in spec.solar_meter_serials
        sp_id = f"SP-SIM-{m_idx + 1:07d}"
        for i_idx, ts in enumerate(timestamps):
            delivered = deterministic_kwh(spec.base_kwh, m_idx, i_idx)
            received = ""
            if is_solar and spec.include_solar_export:
                received = str(
                    (Decimal("0.350") + Decimal(i_idx % 4) * Decimal("0.050")).quantize(
                        Decimal("0.001")
                    )
                )
            voltage = f"{240.0 + ((m_idx + i_idx) % 5) * 0.2:.1f}"
            buf.append(
                f"{serial},{sp_id},{ts.isoformat()},{spec.interval_minutes},"
                f"{delivered},{received},{voltage},VALID,kWh,{interval_prof}\n"
            )
            row_counter += 1
            yield from _flush_if_ready()

    base_ts = spec.start_utc.astimezone(UTC)

    for idx in range(inj.unknown_meter_rows):
        ts = base_ts + timedelta(minutes=spec.interval_minutes * (idx + 1))
        buf.append(
            f"UNKNOWN-MTR-{idx + 1:06d},SP-UNK-{idx + 1:06d},{ts.isoformat()},"
            f"{spec.interval_minutes},1.500,,240.0,VALID,kWh,{interval_prof}\n"
        )
        row_counter += 1
        yield from _flush_if_ready()

    for idx in range(inj.negative_non_solar_rows):
        ts = base_ts + timedelta(
            minutes=spec.interval_minutes * (spec.intervals_per_meter + idx + 1)
        )
        buf.append(
            f"{target_serial},{target_sp_id},{ts.isoformat()},"
            f"{spec.interval_minutes},-2.750,,240.0,VALID,kWh,{interval_prof}\n"
        )
        row_counter += 1
        yield from _flush_if_ready()

    if dst_dates.spring_forward_gap_local is not None and dst_dates.spring_forward_gap_minutes > 0:
        for idx in range(inj.impossible_dst_rows):
            gap_dt = dst_dates.spring_forward_gap_local + timedelta(
                minutes=idx % dst_dates.spring_forward_gap_minutes
            )
            buf.append(
                f"{target_serial},{target_sp_id},{gap_dt.isoformat()},"
                f"{spec.interval_minutes},1.100,,240.0,VALID,kWh,{interval_prof}\n"
            )
            row_counter += 1
            yield from _flush_if_ready()

    if (
        dst_dates.fall_back_ambiguous_local is not None
        and dst_dates.fall_back_ambiguous_minutes > 0
    ):
        for idx in range(inj.ambiguous_dst_rows):
            ambig_dt = dst_dates.fall_back_ambiguous_local + timedelta(
                minutes=idx % dst_dates.fall_back_ambiguous_minutes
            )
            buf.append(
                f"{target_serial},{target_sp_id},{ambig_dt.isoformat()},"
                f"{spec.interval_minutes},1.200,,240.0,VALID,kWh,{interval_prof}\n"
            )
            row_counter += 1
            yield from _flush_if_ready()

    for idx in range(inj.register_rollover_pairs):
        day_1 = base_ts + timedelta(days=2 + idx * 2)
        day_2 = day_1 + timedelta(days=1)
        buf.append(
            f"{target_serial},{target_sp_id},{day_1.isoformat()},1440,"
            f"99995.0,,240.0,VALID,kWh,{daily_prof}\n"
            f"{target_serial},{target_sp_id},{day_2.isoformat()},1440,"
            f"00010.5,,240.0,VALID,kWh,{daily_prof}\n"
        )
        row_counter += 2
        yield from _flush_if_ready()

    for idx in range(inj.corrupt_rows):
        ts = base_ts + timedelta(
            minutes=spec.interval_minutes * (spec.intervals_per_meter + idx + 50)
        )
        buf.append(
            f"{target_serial},{target_sp_id},{ts.isoformat()},"
            f"{spec.interval_minutes},NOT_A_NUMBER,,240.0,VALID,kWh,{interval_prof}\n"
        )
        row_counter += 1
        yield from _flush_if_ready()

    if buf:
        yield "".join(buf).encode("utf-8")


def generate_cmep_csv_bytes(spec: IntervalGenerationSpec) -> bytes:
    """Materialize a Landis+Gyr CMEP CSV payload as bytes."""
    return b"".join(iter_cmep_csv_chunks(spec))
