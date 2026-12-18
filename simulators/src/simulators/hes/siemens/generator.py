"""Streaming NDJSON interval generator for Siemens EnergyIP HES."""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import UTC, timedelta
from decimal import Decimal

from energy.entities.models import ProfileType
from seedwork import JsonDict
from simulators.common.payload_spec import (
    IntervalGenerationSpec,
    deterministic_kwh,
    iter_utc_interval_timestamps,
    resolve_dst_injection_times,
)


def iter_energyip_ndjson_chunks(
    spec: IntervalGenerationSpec,
    *,
    use_wh_units: bool = True,
    rows_per_chunk: int = 2_000,
) -> Iterator[bytes]:
    """Stream Siemens EnergyIP NDJSON interval records in bounded O(1) memory chunks.

    Supports all ``ErrorInjectionProfile`` fields (including timezone-derived DST transitions and
    ``DAILY_BILLING`` cumulative register rollovers).
    """
    if isinstance(rows_per_chunk, bool) or rows_per_chunk < 1:
        raise ValueError(f"rows_per_chunk must be >= 1, got {rows_per_chunk!r}")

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
    target_sp_id = f"SP-SIE-{target_idx + 1:07d}"

    dst_dates = resolve_dst_injection_times(spec)
    buf: list[str] = []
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
        sp_id = f"SP-SIE-{m_idx + 1:07d}"
        for i_idx, ts in enumerate(timestamps):
            kwh = deterministic_kwh(spec.base_kwh, m_idx, i_idx)
            row: JsonDict = {
                "meter_identifier": serial,
                "service_point_id": sp_id,
                "interval_end": ts.isoformat(),
                "interval_length_minutes": spec.interval_minutes,
                "profile_type": interval_prof,
                "status": "VALID",
            }
            if use_wh_units:
                row["import_wh"] = int((kwh * Decimal("1000")).quantize(Decimal("1")))
                if is_solar and spec.include_solar_export:
                    row["export_wh"] = 250 + (i_idx % 4) * 50
            else:
                row["delivered_kwh"] = str(kwh)
                if is_solar and spec.include_solar_export:
                    row["received_kwh"] = "0.300"
            buf.append(json.dumps(row, separators=(",", ":")) + "\n")
            row_counter += 1
            yield from _flush_if_ready()

    base_ts = spec.start_utc.astimezone(UTC)

    for idx in range(inj.unknown_meter_rows):
        ts = base_ts + timedelta(minutes=spec.interval_minutes * (idx + 1))
        row = {
            "meter_identifier": f"UNKNOWN-SIE-{idx + 1:06d}",
            "service_point_id": f"SP-UNK-{idx + 1:06d}",
            "interval_end": ts.isoformat(),
            "interval_length_minutes": spec.interval_minutes,
            "profile_type": interval_prof,
            "import_wh": 1500,
            "status": "VALID",
        }
        buf.append(json.dumps(row, separators=(",", ":")) + "\n")
        row_counter += 1
        yield from _flush_if_ready()

    for idx in range(inj.negative_non_solar_rows):
        ts = base_ts + timedelta(
            minutes=spec.interval_minutes * (spec.intervals_per_meter + idx + 1)
        )
        row = {
            "meter_identifier": target_serial,
            "service_point_id": target_sp_id,
            "interval_end": ts.isoformat(),
            "interval_length_minutes": spec.interval_minutes,
            "profile_type": interval_prof,
            "import_wh": -3500,
            "status": "VALID",
        }
        buf.append(json.dumps(row, separators=(",", ":")) + "\n")
        row_counter += 1
        yield from _flush_if_ready()

    if dst_dates.spring_forward_gap_local is not None and dst_dates.spring_forward_gap_minutes > 0:
        for idx in range(inj.impossible_dst_rows):
            gap_dt = dst_dates.spring_forward_gap_local + timedelta(
                minutes=idx % dst_dates.spring_forward_gap_minutes
            )
            row = {
                "meter_identifier": target_serial,
                "service_point_id": target_sp_id,
                "interval_end": gap_dt.isoformat(),
                "interval_length_minutes": spec.interval_minutes,
                "profile_type": interval_prof,
                "import_wh": 1100,
                "status": "VALID",
            }
            buf.append(json.dumps(row, separators=(",", ":")) + "\n")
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
            row = {
                "meter_identifier": target_serial,
                "service_point_id": target_sp_id,
                "interval_end": ambig_dt.isoformat(),
                "interval_length_minutes": spec.interval_minutes,
                "profile_type": interval_prof,
                "import_wh": 1200,
                "status": "VALID",
            }
            buf.append(json.dumps(row, separators=(",", ":")) + "\n")
            row_counter += 1
            yield from _flush_if_ready()

    for idx in range(inj.register_rollover_pairs):
        day_1 = base_ts + timedelta(days=2 + idx * 2)
        day_2 = day_1 + timedelta(days=1)
        for day_ts, val in ((day_1, "99995.0"), (day_2, "00010.5")):
            row = {
                "meter_identifier": target_serial,
                "service_point_id": target_sp_id,
                "interval_end": day_ts.isoformat(),
                "interval_length_minutes": 1440,
                "profile_type": daily_prof,
                "delivered_kwh": val,
                "status": "VALID",
            }
            buf.append(json.dumps(row, separators=(",", ":")) + "\n")
            row_counter += 1
            yield from _flush_if_ready()

    for idx in range(inj.corrupt_rows):
        buf.append(f'{{"meter_identifier":"{target_serial}","corrupt": true, broken_json_{idx}\n')
        row_counter += 1
        yield from _flush_if_ready()

    if buf:
        yield "".join(buf).encode("utf-8")


def generate_energyip_ndjson_bytes(
    spec: IntervalGenerationSpec,
    *,
    use_wh_units: bool = True,
) -> bytes:
    """Materialize a Siemens EnergyIP NDJSON payload as bytes."""
    return b"".join(iter_energyip_ndjson_chunks(spec, use_wh_units=use_wh_units))
