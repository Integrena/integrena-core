"""Streaming MultiSpeak XML generator for Itron OpenWay / ChoiceConnect HES."""

from __future__ import annotations

import html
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

_MULTISPEAK_XML_HEADER = (
    '<?xml version="1.0" encoding="UTF-8"?>\n'
    '<MultiSpeakReadings xmlns="http://www.multispeak.org/Version_4.1_Release">\n'
)
_MULTISPEAK_XML_FOOTER = "</MultiSpeakReadings>\n"


def _xml_attr(value: str) -> str:
    return html.escape(value, quote=True)


def iter_multispeak_xml_chunks(
    spec: IntervalGenerationSpec,
    *,
    rows_per_chunk: int = 2_000,
) -> Iterator[bytes]:
    """Stream MultiSpeak 4.1 XML in O(1) memory chunks (scales cleanly to multi-GB files).

    Supports deterministic injection of timezone-derived DST transitions, cumulative
    ``DAILY_BILLING`` 5-digit register rollovers (``99995.0 -> 00010.5`` -> ``+15.5 kWh``),
    negative readings, unknown meters, and corrupt rows.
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
    target_sp_id = f"SP-ITR-{target_idx + 1:07d}"

    dst_dates = resolve_dst_injection_times(spec)
    buf: list[str] = [_MULTISPEAK_XML_HEADER]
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
        esc_serial = _xml_attr(serial)
        sp_id = f"SP-ITR-{m_idx + 1:07d}"
        is_solar = serial in spec.solar_meter_serials
        buf.append(f'  <Meter meterNumber="{esc_serial}" servicePointID="{sp_id}">\n')
        for i_idx, ts in enumerate(timestamps):
            val = deterministic_kwh(spec.base_kwh, m_idx, i_idx)
            received_xml = ""
            if is_solar and spec.include_solar_export:
                exp = (Decimal("0.400") + Decimal(i_idx % 3) * Decimal("0.100")).quantize(
                    Decimal("0.001")
                )
                received_xml = f"<kwhReceived>{exp}</kwhReceived>"
            buf.append(
                f"    <Reading>"
                f"<readingTime>{ts.isoformat()}</readingTime>"
                f"<intervalMinutes>{spec.interval_minutes}</intervalMinutes>"
                f"<profileType>{interval_prof}</profileType>"
                f"<kwhDelivered>{val}</kwhDelivered>"
                f"{received_xml}"
                f"<quality>VALID</quality>"
                f"<unit>kWh</unit>"
                f"</Reading>\n"
            )
            row_counter += 1
            yield from _flush_if_ready()
        buf.append("  </Meter>\n")

    base_ts = spec.start_utc.astimezone(UTC)

    for idx in range(inj.unknown_meter_rows):
        ts = base_ts + timedelta(minutes=spec.interval_minutes * (idx + 1))
        buf.append(
            f'  <Meter meterNumber="UNKNOWN-ITR-{idx + 1:06d}" servicePointID="SP-UNK-{idx + 1:06d}">\n'
            f"    <Reading><readingTime>{ts.isoformat()}</readingTime>"
            f"<intervalMinutes>{spec.interval_minutes}</intervalMinutes>"
            f"<profileType>{interval_prof}</profileType>"
            f"<kwhDelivered>1.750</kwhDelivered><quality>VALID</quality><unit>kWh</unit></Reading>\n"
            f"  </Meter>\n"
        )
        row_counter += 1
        yield from _flush_if_ready()

    has_target_injections = bool(
        inj.negative_non_solar_rows
        or inj.impossible_dst_rows
        or inj.ambiguous_dst_rows
        or inj.register_rollover_pairs
        or inj.corrupt_rows
    )
    if has_target_injections:
        esc_target = _xml_attr(target_serial)
        buf.append(f'  <Meter meterNumber="{esc_target}" servicePointID="{target_sp_id}">\n')
        for idx in range(inj.negative_non_solar_rows):
            ts = base_ts + timedelta(
                minutes=spec.interval_minutes * (spec.intervals_per_meter + idx + 1)
            )
            buf.append(
                f"    <Reading><readingTime>{ts.isoformat()}</readingTime>"
                f"<intervalMinutes>{spec.interval_minutes}</intervalMinutes>"
                f"<profileType>{interval_prof}</profileType>"
                f"<kwhDelivered>-4.250</kwhDelivered><quality>VALID</quality><unit>kWh</unit></Reading>\n"
            )
            row_counter += 1
            yield from _flush_if_ready()

        if (
            dst_dates.spring_forward_gap_local is not None
            and dst_dates.spring_forward_gap_minutes > 0
        ):
            for idx in range(inj.impossible_dst_rows):
                gap_dt = dst_dates.spring_forward_gap_local + timedelta(
                    minutes=idx % dst_dates.spring_forward_gap_minutes
                )
                buf.append(
                    f"    <Reading><readingTime>{gap_dt.isoformat()}</readingTime>"
                    f"<intervalMinutes>{spec.interval_minutes}</intervalMinutes>"
                    f"<profileType>{interval_prof}</profileType>"
                    f"<kwhDelivered>1.100</kwhDelivered><quality>VALID</quality><unit>kWh</unit></Reading>\n"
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
                    f"    <Reading><readingTime>{ambig_dt.isoformat()}</readingTime>"
                    f"<intervalMinutes>{spec.interval_minutes}</intervalMinutes>"
                    f"<profileType>{interval_prof}</profileType>"
                    f"<kwhDelivered>1.200</kwhDelivered><quality>VALID</quality><unit>kWh</unit></Reading>\n"
                )
                row_counter += 1
                yield from _flush_if_ready()

        for idx in range(inj.register_rollover_pairs):
            day_1 = base_ts + timedelta(days=2 + idx * 2)
            day_2 = day_1 + timedelta(days=1)
            buf.append(
                f"    <Reading><readingTime>{day_1.isoformat()}</readingTime>"
                f"<intervalMinutes>1440</intervalMinutes>"
                f"<profileType>{daily_prof}</profileType>"
                f"<kwhDelivered>99995.0</kwhDelivered><quality>VALID</quality><unit>kWh</unit></Reading>\n"
                f"    <Reading><readingTime>{day_2.isoformat()}</readingTime>"
                f"<intervalMinutes>1440</intervalMinutes>"
                f"<profileType>{daily_prof}</profileType>"
                f"<kwhDelivered>00010.5</kwhDelivered><quality>VALID</quality><unit>kWh</unit></Reading>\n"
            )
            row_counter += 2
            yield from _flush_if_ready()

        for idx in range(inj.corrupt_rows):
            ts = base_ts + timedelta(
                minutes=spec.interval_minutes * (spec.intervals_per_meter + idx + 100)
            )
            buf.append(
                f"    <Reading><readingTime>{ts.isoformat()}</readingTime>"
                f"<intervalMinutes>{spec.interval_minutes}</intervalMinutes>"
                f"<profileType>{interval_prof}</profileType>"
                f"<kwhDelivered>CORRUPT_VALUE</kwhDelivered><quality>VALID</quality><unit>kWh</unit></Reading>\n"
            )
            row_counter += 1
            yield from _flush_if_ready()
        buf.append("  </Meter>\n")

    buf.append(_MULTISPEAK_XML_FOOTER)
    yield "".join(buf).encode("utf-8")


def generate_multispeak_xml_bytes(spec: IntervalGenerationSpec) -> bytes:
    """Materialize a MultiSpeak XML payload as bytes."""
    return b"".join(iter_multispeak_xml_chunks(spec))
