"""True O(1)-memory streaming ZONOS DLMS/COSEM OBIS DBRead JSON profile generator."""

from __future__ import annotations

import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal

from energy.entities.models import ProfileType
from seedwork import JsonDict, JsonValue


@dataclass(frozen=True)
class ZonosBillingProfileSpec:
    """Configuration for generating ZONOS DLMS/OBIS billing profile envelopes."""

    meter_serials: tuple[str, ...]
    captured_at_utc: datetime = datetime(2026, 10, 31, 23, 59, 0, tzinfo=UTC)
    max_demand_measured_at_utc: datetime = datetime(2026, 10, 7, 14, 15, 0, tzinfo=UTC)
    tou_tier_count: int = 8
    revision: int = 0
    include_power_fail_bit: bool = False
    include_superseding_revision: bool = False
    corrupt_records: int = 0

    def __post_init__(self) -> None:
        if not self.meter_serials:
            raise ValueError("meter_serials must be non-empty")
        if self.captured_at_utc.tzinfo is None or self.captured_at_utc.utcoffset() is None:
            raise ValueError("captured_at_utc must be timezone-aware UTC")
        if (
            self.max_demand_measured_at_utc.tzinfo is None
            or self.max_demand_measured_at_utc.utcoffset() is None
        ):
            raise ValueError("max_demand_measured_at_utc must be timezone-aware UTC")
        if isinstance(self.tou_tier_count, bool) or not 1 <= self.tou_tier_count <= 8:
            raise ValueError(f"tou_tier_count must be in [1, 8], got {self.tou_tier_count!r}")
        if isinstance(self.revision, bool) or self.revision < 0:
            raise ValueError(f"revision must be >= 0, got {self.revision!r}")
        if isinstance(self.corrupt_records, bool) or self.corrupt_records < 0:
            raise ValueError(f"corrupt_records must be >= 0, got {self.corrupt_records!r}")


def _build_billing_record(
    *,
    meter_serial: str,
    meter_index: int,
    captured_at_utc: datetime,
    max_demand_measured_at_utc: datetime,
    tou_tier_count: int,
    revision: int,
    status_word: int,
) -> JsonDict:
    rev_bump = Decimal(revision) * Decimal("0.500")
    total_kwh = (
        Decimal("1250.000") + Decimal(meter_index) * Decimal("10.250") + rev_bump
    ).quantize(Decimal("0.001"))
    metered_values: list[JsonValue] = [
        {
            "registerId": "1-0:1.8.0*255",
            "value": str(total_kwh),
            "unit": "kWh",
            "measuredAt": captured_at_utc.isoformat(),
        }
    ]
    for tier in range(1, tou_tier_count + 1):
        tier_val = (Decimal("120.000") + Decimal(tier * 5 + meter_index) + rev_bump).quantize(
            Decimal("0.001")
        )
        metered_values.append(
            {
                "registerId": f"1-0:1.8.{tier}*255",
                "value": str(tier_val),
                "unit": "kWh",
                "measuredAt": captured_at_utc.isoformat(),
            }
        )

    kvah_val = (total_kwh * Decimal("1.04")).quantize(Decimal("0.001"))
    max_kw = (Decimal("18.450") + Decimal(meter_index % 10) + rev_bump).quantize(Decimal("0.001"))
    max_kva = (max_kw * Decimal("1.05")).quantize(Decimal("0.001"))

    metered_values.extend(
        [
            {
                "registerId": "1-0:9.8.0*255",
                "value": str(kvah_val),
                "unit": "kVAh",
                "measuredAt": captured_at_utc.isoformat(),
            },
            {
                "registerId": "1-0:1.6.0*255",
                "value": str(max_kw),
                "unit": "kW",
                "measuredAt": max_demand_measured_at_utc.isoformat(),
            },
            {
                "registerId": "1-0:9.6.0*255",
                "value": str(max_kva),
                "unit": "kVA",
                "measuredAt": max_demand_measured_at_utc.isoformat(),
            },
        ]
    )
    return {
        "tags": {
            "meterSerial": meter_serial,
            "servicePointId": f"SP-ZON-{meter_index + 1:07d}",
        },
        "capturedAt": captured_at_utc.isoformat(),
        "profileType": ProfileType.MONTHLY_BILLING.value,
        "revision": revision,
        "statusWord": status_word,
        "readingReason": 0,
        "dataSource": 0,
        "meteredValues": metered_values,
    }


def _iter_billing_records(spec: ZonosBillingProfileSpec) -> Iterator[JsonDict]:
    status_word = 0x08 if spec.include_power_fail_bit else 0
    captured = spec.captured_at_utc.astimezone(UTC)
    max_demand_ts = spec.max_demand_measured_at_utc.astimezone(UTC)

    for idx, serial in enumerate(spec.meter_serials):
        yield _build_billing_record(
            meter_serial=serial,
            meter_index=idx,
            captured_at_utc=captured,
            max_demand_measured_at_utc=max_demand_ts,
            tou_tier_count=spec.tou_tier_count,
            revision=spec.revision,
            status_word=status_word,
        )
        if spec.include_superseding_revision:
            yield _build_billing_record(
                meter_serial=serial,
                meter_index=idx,
                captured_at_utc=captured,
                max_demand_measured_at_utc=max_demand_ts,
                tou_tier_count=spec.tou_tier_count,
                revision=spec.revision + 1,
                status_word=0,
            )

    for idx in range(spec.corrupt_records):
        yield {
            "tags": {"meterSerial": spec.meter_serials[0]},
            "capturedAt": captured.isoformat(),
            "revision": spec.revision,
            "statusWord": 0,
            "meteredValues": [],
            "corruptIndex": idx,
        }


def iter_zonos_profile_chunks(
    spec: ZonosBillingProfileSpec,
    *,
    records_per_chunk: int = 500,
) -> Iterator[bytes]:
    """Stream ZONOS DBRead JSON envelope bytes in O(1) memory chunks matching ``ZonosProfileParser``."""
    if isinstance(records_per_chunk, bool) or records_per_chunk < 1:
        raise ValueError(f"records_per_chunk must be >= 1, got {records_per_chunk!r}")

    buf: list[str] = ['{"success":true,"value":[']
    buffered_records = 0
    emitted_any = False

    for record in _iter_billing_records(spec):
        prefix = "," if emitted_any else ""
        buf.append(prefix + json.dumps(record, separators=(",", ":")))
        emitted_any = True
        buffered_records += 1
        if buffered_records >= records_per_chunk:
            yield "".join(buf).encode("utf-8")
            buf = []
            buffered_records = 0

    buf.append("]}")
    yield "".join(buf).encode("utf-8")


def generate_zonos_profile_bytes(
    spec: ZonosBillingProfileSpec,
    *,
    records_per_chunk: int = 500,
) -> bytes:
    """Materialize a ZONOS DBRead profile JSON payload as bytes."""
    return b"".join(iter_zonos_profile_chunks(spec, records_per_chunk=records_per_chunk))
