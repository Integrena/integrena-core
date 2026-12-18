"""Unit tests for vectorized Polars Pre-VEE energy edge cases & principal audit regressions."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal

import pyarrow as pa
import pytest

from energy.entities.models import (
    HesVendor,
    MeterAssetVeeSnapshot,
    MeterEventSeverity,
    ProfileType,
    QualityFlag,
    QuarantineReasonCode,
)
from energy.logic.vee.engine_rules import (
    DstAmbiguousPolicy,
    OutageClusteringPolicy,
    PolarsPreVeeEngine,
    VeePolicy,
    compute_register_delta,
    register_modulus,
    resolve_timestamp,
)
from energy.logic.vee.ports.storage import BatchIngestContext
from energy.logic.vee.schemas import RAW_PARSED_SCHEMA


@dataclass(frozen=True)
class _TestRawRow:
    meter_serial: str | None = "MTR-1"
    service_point_id: str | None = None
    profile_type: str = ProfileType.INTERVAL_LOAD.value
    obis_code: str | None = "1-0:1.8.0*255"
    raw_captured_at: str | None = None
    raw_measured_at: str | None = "2026-10-15T12:00:00Z"
    interval_minutes: int | None = 15
    raw_value: str | None = "1.500"
    unit: str | None = "kWh"
    revision: int = 0
    status_word: int = 0
    reading_reason: int = 1
    data_source: int = 1
    voltage_v: float | None = 240.0
    vendor_quality_flag: str = QualityFlag.VALIDATED.value
    raw_byte_offset: int = 0
    raw_byte_length: int = 60
    parse_error_code: str | None = None
    parse_error_detail: str | None = None


def _rows_to_table(rows: list[_TestRawRow]) -> pa.Table:
    return pa.Table.from_arrays(
        [
            pa.array(list(range(len(rows))), type=pa.int64()),
            pa.array([r.meter_serial for r in rows], type=pa.string()),
            pa.array([r.service_point_id for r in rows], type=pa.string()),
            pa.array([r.profile_type for r in rows], type=pa.string()),
            pa.array([r.obis_code for r in rows], type=pa.string()),
            pa.array(
                [
                    r.raw_captured_at if r.raw_captured_at is not None else r.raw_measured_at
                    for r in rows
                ],
                type=pa.string(),
            ),
            pa.array([r.raw_measured_at for r in rows], type=pa.string()),
            pa.array([r.interval_minutes for r in rows], type=pa.int32()),
            pa.array([r.raw_value for r in rows], type=pa.string()),
            pa.array([r.unit for r in rows], type=pa.string()),
            pa.array([r.revision for r in rows], type=pa.int32()),
            pa.array([r.status_word for r in rows], type=pa.int64()),
            pa.array([r.reading_reason for r in rows], type=pa.int32()),
            pa.array([r.data_source for r in rows], type=pa.int32()),
            pa.array([r.voltage_v for r in rows], type=pa.float64()),
            pa.array([r.vendor_quality_flag for r in rows], type=pa.string()),
            pa.array([r.raw_byte_offset for r in rows], type=pa.int64()),
            pa.array([r.raw_byte_length for r in rows], type=pa.int32()),
            pa.array([r.parse_error_code for r in rows], type=pa.string()),
            pa.array([r.parse_error_detail for r in rows], type=pa.string()),
        ],
        schema=RAW_PARSED_SCHEMA,
    )


def _make_asset(
    serial: str,
    *,
    iana_timezone: str = "America/Chicago",
    effective_from: datetime = datetime(2026, 1, 1, tzinfo=UTC),
    effective_to: datetime | None = None,
    service_point_id: str = "SP-100",
    feeder_id: str = "FDR-101",
    transformer_id: str = "TX-101",
    multiplier: Decimal = Decimal("1"),
    register_digits: int = 5,
    is_solar_bidirectional: bool = False,
) -> MeterAssetVeeSnapshot:
    return MeterAssetVeeSnapshot(
        meter_serial=serial,
        effective_from_utc=effective_from,
        effective_to_utc=effective_to,
        iana_timezone=iana_timezone,
        multiplier=multiplier,
        register_digits=register_digits,
        is_solar_bidirectional=is_solar_bidirectional,
        service_point_code=service_point_id,
        feeder_id=feeder_id,
        transformer_id=transformer_id,
    )


def _row(
    *,
    meter_serial: str | None = "MTR-1",
    obis_code: str | None = "1-0:1.8.0*255",
    raw_measured_at: str | None = "2026-10-15T12:00:00Z",
    raw_captured_at: str | None = None,
    raw_value: str | None = "1.500",
    unit: str | None = "kWh",
    profile_type: str = ProfileType.INTERVAL_LOAD.value,
    revision: int = 0,
    status_word: int = 0,
    voltage_v: float | None = 240.0,
    interval_minutes: int | None = 15,
    vendor_quality_flag: str = QualityFlag.VALIDATED.value,
    byte_idx: int = 0,
) -> _TestRawRow:
    return _TestRawRow(
        meter_serial=meter_serial,
        profile_type=profile_type,
        obis_code=obis_code,
        raw_captured_at=raw_captured_at,
        raw_measured_at=raw_measured_at,
        interval_minutes=interval_minutes,
        raw_value=raw_value,
        unit=unit,
        revision=revision,
        status_word=status_word,
        voltage_v=voltage_v,
        vendor_quality_flag=vendor_quality_flag,
        raw_byte_offset=byte_idx * 64,
        raw_byte_length=60,
    )


def _ctx(batch_id: str = "ig_bat_vee_01") -> BatchIngestContext:
    return BatchIngestContext(
        batch_id=batch_id,
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="batch.json",
    )


@pytest.mark.unit
def test_dst_spring_forward_quarantines_nonexistent_gap_timestamp() -> None:
    res = resolve_timestamp("2026-03-08T02:15:00", iana_timezone="America/Chicago")
    assert res.is_err
    assert res.unwrap_err().code == QuarantineReasonCode.INVALID_TIMESTAMP.value


@pytest.mark.unit
def test_dst_fall_back_monotonic_fold_produces_distinct_utc_instants() -> None:
    tracker: dict[tuple[str, str, str], int] = {}
    first = resolve_timestamp(
        "2026-11-01T01:15:00",
        iana_timezone="America/Chicago",
        ambiguous_policy=DstAmbiguousPolicy.MONOTONIC_FOLD,
        ambiguous_seen_counts=tracker,
        series_key=("MTR-1", "1-0:1.8.0*255"),
    ).unwrap()
    second = resolve_timestamp(
        "2026-11-01T01:15:00",
        iana_timezone="America/Chicago",
        ambiguous_policy=DstAmbiguousPolicy.MONOTONIC_FOLD,
        ambiguous_seen_counts=tracker,
        series_key=("MTR-1", "1-0:1.8.0*255"),
    ).unwrap()
    third = resolve_timestamp(
        "2026-11-01T01:15:00",
        iana_timezone="America/Chicago",
        ambiguous_policy=DstAmbiguousPolicy.MONOTONIC_FOLD,
        ambiguous_seen_counts=tracker,
        series_key=("MTR-1", "1-0:1.8.0*255"),
    )

    assert first.utc == datetime(2026, 11, 1, 6, 15, tzinfo=UTC)
    assert second.utc == datetime(2026, 11, 1, 7, 15, tzinfo=UTC)
    assert first.is_dst_transition is True
    assert second.was_ambiguous_resolved is True
    assert third.is_err
    assert third.unwrap_err().code == QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.value


@pytest.mark.unit
def test_dst_explicit_offset_fallback_tags_dst_ambiguous_resolved() -> None:
    resolved = resolve_timestamp(
        "2026-11-01T01:30:00-05:00",
        iana_timezone="America/Chicago",
    ).unwrap()
    assert resolved.utc == datetime(2026, 11, 1, 6, 30, tzinfo=UTC)
    assert resolved.is_dst_transition is True
    assert resolved.was_ambiguous_resolved is True


@pytest.mark.unit
def test_mixed_offset_batch_does_not_crash_polars_timestamp_parser() -> None:
    """Regression for BLOCKER B1: mixed-offset aware rows must never crash batch evaluation."""
    asset = _make_asset("MTR-B1", iana_timezone="America/Chicago")
    raw = _rows_to_table(
        [
            _row(
                meter_serial="MTR-B1",
                raw_measured_at="2026-10-15T12:00:00+05:30",
                raw_value="1.0",
            ),
            _row(
                meter_serial="MTR-B1",
                raw_measured_at="2026-10-15T12:15:00-05:00",
                raw_value="2.0",
            ),
            _row(
                meter_serial="MTR-B1",
                raw_measured_at="2026-10-15T12:30:00",
                raw_value="3.0",
            ),
            _row(
                meter_serial="MTR-B1",
                raw_measured_at="not-a-timestamp",
                raw_value="4.0",
            ),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/b1.json",
            meter_assets=[asset],
        )
        .unwrap()
    )
    assert res.counts.is_zero_loss_balanced
    assert res.counts.valid_row_count == 3
    assert res.counts.quarantined_row_count == 1
    assert (
        res.quarantine_table.to_pylist()[0]["reason_code"]
        == QuarantineReasonCode.INVALID_TIMESTAMP.value
    )


@pytest.mark.unit
def test_unknown_meter_with_naive_timestamp_quarantines_without_null_tz_crash() -> None:
    """Regression for BLOCKER B2: NULL asset timezone must not crash Polars tz localization."""
    known = _make_asset("MTR-KNOWN", iana_timezone="America/Chicago")
    raw = _rows_to_table(
        [
            _row(meter_serial="MTR-KNOWN", raw_measured_at="2026-10-15T12:00:00", raw_value="1.5"),
            _row(
                meter_serial="MTR-UNKNOWN",
                raw_measured_at="2026-10-15T12:00:00",
                raw_value="2.5",
            ),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/b2.json",
            meter_assets=[known],
        )
        .unwrap()
    )
    assert res.counts.is_zero_loss_balanced
    assert res.counts.valid_row_count == 1
    assert res.counts.quarantined_row_count == 1
    assert (
        res.quarantine_table.to_pylist()[0]["reason_code"]
        == QuarantineReasonCode.UNKNOWN_METER_ASSET.value
    )


@pytest.mark.unit
def test_dst_25h_batch_preserves_both_repeated_hours_in_silver() -> None:
    asset = _make_asset("MTR-DST", iana_timezone="America/Chicago")
    raw = _rows_to_table(
        [
            _row(meter_serial="MTR-DST", raw_measured_at="2026-11-01T01:15:00", raw_value="1.2"),
            _row(meter_serial="MTR-DST", raw_measured_at="2026-11-01T01:15:00", raw_value="1.4"),
            _row(meter_serial="MTR-DST", raw_measured_at="2026-03-08T02:15:00", raw_value="1.1"),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/dst.json",
            meter_assets=[asset],
        )
        .unwrap()
    )

    assert res.counts.is_zero_loss_balanced
    assert res.counts.valid_row_count == 2
    assert res.counts.quarantined_row_count == 1
    silver_rows = res.silver_table.to_pylist()
    assert {r["measured_at_utc"] for r in silver_rows} == {
        datetime(2026, 11, 1, 6, 15, tzinfo=UTC),
        datetime(2026, 11, 1, 7, 15, tzinfo=UTC),
    }
    assert all(r["quality_flag"] == QualityFlag.DST_AMBIGUOUS_RESOLVED.value for r in silver_rows)


@pytest.mark.unit
def test_dst_fold_grouping_normalizes_space_preserves_microseconds() -> None:
    """Fold detection groups on parsed naive datetime and preserves microsecond local_timestamp."""
    asset = _make_asset("MTR-FOLD-US", iana_timezone="America/Chicago")
    raw = _rows_to_table(
        [
            _row(
                meter_serial="MTR-FOLD-US",
                raw_measured_at="2026-11-01 01:15:00.123456",
                raw_value="1.0",
            ),
            _row(
                meter_serial="MTR-FOLD-US",
                raw_measured_at="2026-11-01T01:15:00.123456",
                raw_value="2.0",
            ),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/fold_us.json",
            meter_assets=[asset],
        )
        .unwrap()
    )
    assert res.counts.valid_row_count == 2
    rows = sorted(res.silver_table.to_pylist(), key=lambda r: r["measured_at_utc"])
    assert rows[0]["measured_at_utc"] == datetime(2026, 11, 1, 6, 15, 0, 123456, tzinfo=UTC)
    assert rows[1]["measured_at_utc"] == datetime(2026, 11, 1, 7, 15, 0, 123456, tzinfo=UTC)
    assert rows[0]["local_timestamp"] == "2026-11-01T01:15:00.123456-05:00"
    assert rows[1]["local_timestamp"] == "2026-11-01T01:15:00.123456-06:00"


@pytest.mark.unit
def test_dst_quarantine_missing_offset_policy_quarantines_ambiguous_rows() -> None:
    asset = _make_asset("MTR-Q-DST", iana_timezone="America/Chicago")
    raw = _rows_to_table(
        [
            _row(meter_serial="MTR-Q-DST", raw_measured_at="2026-11-01T01:15:00", raw_value="1.2"),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/q_dst.json",
            meter_assets=[asset],
            vee_policy=VeePolicy(dst_ambiguous_policy=DstAmbiguousPolicy.QUARANTINE_MISSING_OFFSET),
        )
        .unwrap()
    )
    assert res.counts.valid_row_count == 0
    assert res.counts.quarantined_row_count == 1
    assert (
        res.quarantine_table.to_pylist()[0]["reason_code"]
        == QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.value
    )


@pytest.mark.unit
def test_dst_third_ambiguous_occurrence_is_quarantined() -> None:
    asset = _make_asset("MTR-DST-3", iana_timezone="America/Chicago")
    raw = _rows_to_table(
        [
            _row(meter_serial="MTR-DST-3", raw_measured_at="2026-11-01T01:15:00", raw_value="1.0"),
            _row(meter_serial="MTR-DST-3", raw_measured_at="2026-11-01T01:15:00", raw_value="2.0"),
            _row(meter_serial="MTR-DST-3", raw_measured_at="2026-11-01T01:15:00", raw_value="3.0"),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/dst3.json",
            meter_assets=[asset],
        )
        .unwrap()
    )
    assert res.counts.is_zero_loss_balanced
    assert res.counts.valid_row_count == 2
    assert res.counts.quarantined_row_count == 1
    assert (
        res.quarantine_table.to_pylist()[0]["reason_code"]
        == QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.value
    )


@pytest.mark.unit
def test_empty_raw_captured_at_falls_back_to_measured_at() -> None:
    asset = _make_asset("MTR-CAP", iana_timezone="America/Chicago")
    raw = _rows_to_table(
        [
            _row(
                meter_serial="MTR-CAP",
                raw_measured_at="2026-10-15T12:00:00Z",
                raw_captured_at="",
                raw_value="3.0",
            ),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/cap.json",
            meter_assets=[asset],
        )
        .unwrap()
    )
    assert res.counts.valid_row_count == 1
    assert res.silver_table.to_pylist()[0]["captured_at_utc"] == datetime(
        2026, 10, 15, 12, 0, tzinfo=UTC
    )


@pytest.mark.unit
def test_dst_fallback_revisions_deduplicate_without_fabricating_second_hour() -> None:
    asset = _make_asset("MTR-DST-REV", iana_timezone="America/Chicago")
    raw = _rows_to_table(
        [
            _row(
                meter_serial="MTR-DST-REV",
                raw_measured_at="2026-11-01T01:15:00",
                raw_captured_at="2026-11-01T07:00:00Z",
                raw_value="1.2",
                revision=0,
            ),
            _row(
                meter_serial="MTR-DST-REV",
                raw_measured_at="2026-11-01T01:15:00",
                raw_captured_at="2026-11-01T09:00:00Z",
                raw_value="1.9",
                revision=1,
            ),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/dst_rev.json",
            meter_assets=[asset],
        )
        .unwrap()
    )

    assert res.counts.is_zero_loss_balanced
    assert res.counts.valid_row_count == 1
    assert res.counts.duplicate_row_count == 1
    row = res.silver_table.to_pylist()[0]
    assert row["revision"] == 1
    assert row["value"] == Decimal("1.900000")
    assert row["measured_at_utc"] == datetime(2026, 11, 1, 6, 15, tzinfo=UTC)


@pytest.mark.unit
def test_dst_cross_timezone_scd2_swap_preserves_both_fallback_hours() -> None:
    swap_utc = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    old_chicago = _make_asset(
        "MTR-XTZ",
        iana_timezone="America/Chicago",
        effective_from=datetime(2026, 1, 1, tzinfo=UTC),
        effective_to=swap_utc,
        service_point_id="SP-CHI",
    )
    new_ny = _make_asset(
        "MTR-XTZ",
        iana_timezone="America/New_York",
        effective_from=swap_utc,
        effective_to=None,
        service_point_id="SP-NYC",
    )
    raw = _rows_to_table(
        [
            _row(meter_serial="MTR-XTZ", raw_measured_at="2026-11-01T01:15:00", raw_value="2.0"),
            _row(meter_serial="MTR-XTZ", raw_measured_at="2026-11-01T01:15:00", raw_value="3.0"),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/xtz.json",
            meter_assets=[old_chicago, new_ny],
        )
        .unwrap()
    )

    assert res.counts.valid_row_count == 2
    rows = res.silver_table.to_pylist()
    assert {r["measured_at_utc"] for r in rows} == {
        datetime(2026, 11, 1, 6, 15, tzinfo=UTC),
        datetime(2026, 11, 1, 7, 15, tzinfo=UTC),
    }
    assert all(r["service_point_id"] == "SP-CHI" for r in rows)


@pytest.mark.unit
def test_cross_timezone_scd2_recovers_historical_non_dst_spring_forward_timestamp() -> None:
    """Meter moved from Phoenix (no DST) to Chicago (DST): historical 02:15 in Phoenix is valid."""
    swap_utc = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    old_phoenix = _make_asset(
        "MTR-PHX-CHI",
        iana_timezone="America/Phoenix",
        effective_from=datetime(2026, 1, 1, tzinfo=UTC),
        effective_to=swap_utc,
        service_point_id="SP-PHX",
    )
    new_chicago = _make_asset(
        "MTR-PHX-CHI",
        iana_timezone="America/Chicago",
        effective_from=swap_utc,
        effective_to=None,
        service_point_id="SP-CHI",
    )
    raw = _rows_to_table(
        [
            _row(
                meter_serial="MTR-PHX-CHI",
                raw_measured_at="2026-03-08T02:15:00",
                raw_value="4.5",
            ),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/phx_chi.json",
            meter_assets=[old_phoenix, new_chicago],
        )
        .unwrap()
    )
    assert res.counts.valid_row_count == 1
    row = res.silver_table.to_pylist()[0]
    assert row["service_point_id"] == "SP-PHX"
    assert row["measured_at_utc"] == datetime(2026, 3, 8, 9, 15, tzinfo=UTC)


@pytest.mark.unit
def test_decimal_overflow_1e25_quarantines_without_crashing_batch() -> None:
    asset = _make_asset("MTR-OVF")
    raw = _rows_to_table(
        [
            _row(meter_serial="MTR-OVF", raw_measured_at="2026-10-15T01:00:00Z", raw_value="1e25"),
            _row(meter_serial="MTR-OVF", raw_measured_at="2026-10-15T01:15:00Z", raw_value="2.5"),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/ovf.json",
            meter_assets=[asset],
        )
        .unwrap()
    )
    assert res.counts.is_zero_loss_balanced
    assert res.counts.valid_row_count == 1
    assert res.counts.quarantined_row_count == 1
    assert (
        res.quarantine_table.to_pylist()[0]["reason_code"]
        == QuarantineReasonCode.IMPLAUSIBLE_SPIKE_THRESHOLD.value
    )


@pytest.mark.unit
def test_exact_decimal_preserves_18_digit_precision_without_float64_rounding() -> None:
    """Regression for BLOCKER B4: large cumulative billing reading retains exact fractional digits."""
    asset = _make_asset("MTR-DEC", register_digits=12, multiplier=Decimal("1"))
    raw = _rows_to_table(
        [
            _row(
                meter_serial="MTR-DEC",
                profile_type=ProfileType.MONTHLY_BILLING.value,
                raw_measured_at="2026-10-31T00:00:00Z",
                raw_value="999999999999.123456",
            )
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/dec.json",
            meter_assets=[asset],
        )
        .unwrap()
    )
    assert res.counts.valid_row_count == 1
    assert res.silver_table.to_pylist()[0]["value"] == Decimal("999999999999.123456")


@pytest.mark.unit
def test_rollover_on_wh_dial_with_ct_multiplier_computes_exact_consumption_delta() -> None:
    asset = _make_asset("MTR-WH", register_digits=5, multiplier=Decimal("40"))
    raw = _rows_to_table(
        [
            _row(
                meter_serial="MTR-WH",
                profile_type=ProfileType.DAILY_BILLING.value,
                raw_measured_at="2026-10-30T00:00:00Z",
                raw_value="99998",
                unit="Wh",
            ),
            _row(
                meter_serial="MTR-WH",
                profile_type=ProfileType.DAILY_BILLING.value,
                raw_measured_at="2026-10-31T00:00:00Z",
                raw_value="12",
                unit="Wh",
            ),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/roll_wh.json",
            meter_assets=[asset],
        )
        .unwrap()
    )
    assert res.rollover_adjusted_count == 1
    rows = res.silver_table.to_pylist()
    assert rows[1]["quality_flag"] == QualityFlag.REGISTER_ROLLOVER_ADJUSTED.value
    assert rows[1]["consumption_delta"] == Decimal("0.560000")


@pytest.mark.unit
def test_cumulative_rollover_isolates_daily_from_monthly_billing_series() -> None:
    """Regression for BLOCKER B3: DAILY_BILLING and MONTHLY_BILLING must not cross-contaminate."""
    asset = _make_asset("MTR-B3", register_digits=5)
    raw = _rows_to_table(
        [
            _row(
                meter_serial="MTR-B3",
                profile_type=ProfileType.DAILY_BILLING.value,
                raw_measured_at="2026-10-30T00:00:00Z",
                raw_value="50000",
            ),
            _row(
                meter_serial="MTR-B3",
                profile_type=ProfileType.MONTHLY_BILLING.value,
                raw_measured_at="2026-10-31T00:00:00Z",
                raw_value="10000",
            ),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/b3.json",
            meter_assets=[asset],
        )
        .unwrap()
    )
    assert res.counts.is_zero_loss_balanced
    assert res.counts.valid_row_count == 2
    assert res.counts.quarantined_row_count == 0


@pytest.mark.unit
def test_cumulative_dial_backward_tamper_recomputes_subsequent_delta() -> None:
    asset = _make_asset("MTR-TMP", register_digits=5)
    raw = _rows_to_table(
        [
            _row(
                meter_serial="MTR-TMP",
                profile_type=ProfileType.DAILY_BILLING.value,
                raw_measured_at="2026-10-29T00:00:00Z",
                raw_value="80000",
            ),
            _row(
                meter_serial="MTR-TMP",
                profile_type=ProfileType.DAILY_BILLING.value,
                raw_measured_at="2026-10-30T00:00:00Z",
                raw_value="70000",
            ),
            _row(
                meter_serial="MTR-TMP",
                profile_type=ProfileType.DAILY_BILLING.value,
                raw_measured_at="2026-10-31T00:00:00Z",
                raw_value="80500",
            ),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/tamper.json",
            meter_assets=[asset],
        )
        .unwrap()
    )
    assert res.counts.is_zero_loss_balanced
    assert res.counts.valid_row_count == 2
    assert res.counts.quarantined_row_count == 1
    assert (
        res.quarantine_table.to_pylist()[0]["reason_code"]
        == QuarantineReasonCode.NEGATIVE_CONSUMPTION_VALUE.value
    )
    silver_rows = sorted(res.silver_table.to_pylist(), key=lambda r: r["measured_at_utc"])
    # Delta on Oct 31 must be computed against Oct 29 (80500 - 80000 = 500), NOT the quarantined 70000!
    assert silver_rows[1]["consumption_delta"] == Decimal("500.000000")


@pytest.mark.unit
def test_six_digit_cumulative_billing_above_interval_ceiling_succeeds() -> None:
    asset = _make_asset("MTR-6D", register_digits=6, multiplier=Decimal("10"))
    raw = _rows_to_table(
        [
            _row(
                meter_serial="MTR-6D",
                profile_type=ProfileType.MONTHLY_BILLING.value,
                raw_measured_at="2026-10-31T00:00:00Z",
                raw_value="450000",
            )
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/6d.json",
            meter_assets=[asset],
            vee_policy=VeePolicy(max_interval_value=Decimal("100000")),
        )
        .unwrap()
    )
    assert res.counts.valid_row_count == 1
    assert res.silver_table.to_pylist()[0]["value"] == Decimal("4500000.000000")


@pytest.mark.unit
def test_negative_leading_power_factor_is_accepted_in_silver() -> None:
    asset = _make_asset("MTR-PF", is_solar_bidirectional=False)
    raw = _rows_to_table(
        [
            _row(
                meter_serial="MTR-PF",
                obis_code="1-0:13.0.0*255",
                unit="1",
                raw_measured_at="2026-10-15T12:00:00Z",
                raw_value="-0.92",
            ),
            _row(
                meter_serial="MTR-PF",
                obis_code="1-0:13.0.0*255",
                unit="1",
                raw_measured_at="2026-10-15T12:15:00Z",
                raw_value="-1.50",
            ),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/pf.json",
            meter_assets=[asset],
        )
        .unwrap()
    )
    assert res.counts.valid_row_count == 1
    assert res.counts.quarantined_row_count == 1
    assert res.silver_table.to_pylist()[0]["value"] == Decimal("-0.920000")


@pytest.mark.unit
def test_solar_der_permits_negative_import_while_rejecting_negative_export() -> None:
    asset = _make_asset("MTR-SOLAR", is_solar_bidirectional=True)
    raw = _rows_to_table(
        [
            _row(meter_serial="MTR-SOLAR", obis_code="1-0:1.8.0*255", raw_value="-4.25"),
            _row(meter_serial="MTR-SOLAR", obis_code="1-0:2.8.0*255", raw_value="-1.00"),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/solar.json",
            meter_assets=[asset],
        )
        .unwrap()
    )
    assert res.counts.valid_row_count == 1
    assert res.counts.quarantined_row_count == 1
    assert res.silver_table.to_pylist()[0]["obis_code"] == "1-0:1.8.0*255"


@pytest.mark.unit
def test_power_fail_partial_takes_precedence_over_dst_resolved() -> None:
    asset = _make_asset("MTR-PF-DST", iana_timezone="America/Chicago")
    raw = _rows_to_table(
        [
            _row(
                meter_serial="MTR-PF-DST",
                raw_measured_at="2026-11-01T01:15:00",
                raw_value="0.5",
                vendor_quality_flag=QualityFlag.POWER_FAIL_PARTIAL.value,
            )
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/pf_dst.json",
            meter_assets=[asset],
        )
        .unwrap()
    )
    assert res.silver_table.to_pylist()[0]["quality_flag"] == QualityFlag.POWER_FAIL_PARTIAL.value


@pytest.mark.unit
def test_unknown_vendor_quality_flag_normalizes_to_raw_unvalidated() -> None:
    asset = _make_asset("MTR-Q-NORM")
    raw = _rows_to_table(
        [
            _row(
                meter_serial="MTR-Q-NORM",
                raw_measured_at="2026-10-15T12:00:00Z",
                raw_value="1.5",
                vendor_quality_flag="VENDOR_GARBAGE_TOKEN",
            )
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/q_norm.json",
            meter_assets=[asset],
        )
        .unwrap()
    )
    assert res.silver_table.to_pylist()[0]["quality_flag"] == QualityFlag.RAW_UNVALIDATED.value


@pytest.mark.unit
def test_dedup_runs_before_spike_guard_so_corrected_revision_wins() -> None:
    asset = _make_asset("MTR-DS")
    raw = _rows_to_table(
        [
            _row(meter_serial="MTR-DS", raw_measured_at="2026-10-15T01:00:00Z", raw_value="2.0"),
            _row(meter_serial="MTR-DS", raw_measured_at="2026-10-15T01:15:00Z", raw_value="2.1"),
            _row(meter_serial="MTR-DS", raw_measured_at="2026-10-15T01:30:00Z", raw_value="2.2"),
            _row(
                meter_serial="MTR-DS",
                raw_measured_at="2026-10-15T01:45:00Z",
                raw_captured_at="2026-10-15T02:00:00Z",
                raw_value="500.0",
                revision=0,
            ),
            _row(
                meter_serial="MTR-DS",
                raw_measured_at="2026-10-15T01:45:00Z",
                raw_captured_at="2026-10-15T03:00:00Z",
                raw_value="2.3",
                revision=1,
            ),
        ]
    )
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/dedup_spike.json",
            meter_assets=[asset],
            vee_policy=VeePolicy(median_spike_multiplier=Decimal("50.0")),
        )
        .unwrap()
    )
    assert res.counts.is_zero_loss_balanced
    assert res.counts.valid_row_count == 4
    assert res.counts.duplicate_row_count == 1
    assert res.counts.quarantined_row_count == 0


@pytest.mark.unit
def test_feeder_outage_clusterer_suppresses_adjacent_bucket_straggler_alerts() -> None:
    assets = [
        _make_asset(f"MTR-F{i}", feeder_id="FDR-OUTAGE", transformer_id=f"TX-{i % 2}")
        for i in range(5)
    ]
    rows = [
        _row(
            meter_serial=f"MTR-F{i}",
            raw_measured_at=f"2026-10-15T04:0{i}:00Z",
            raw_value="0.0",
            voltage_v=0.0,
        )
        for i in range(5)
    ]
    rows.append(
        _row(
            meter_serial="MTR-F0",
            raw_measured_at="2026-10-15T04:16:00Z",
            raw_value="0.0",
            voltage_v=0.0,
        )
    )
    raw = _rows_to_table(rows)
    res = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/outage_straggler.json",
            meter_assets=assets,
            outage_clustering_policy=OutageClusteringPolicy(
                feeder_cluster_threshold_meters=5, time_window_minutes=15
            ),
        )
        .unwrap()
    )

    assert len(res.outage_clusters) == 1
    cluster = res.outage_clusters[0]
    assert cluster.severity is MeterEventSeverity.FEEDER
    assert cluster.transformer_id is None
    assert cluster.outage_meter_count == 5


@pytest.mark.unit
def test_feeder_outage_clusterer_preserves_distinct_transformer_id_per_single_meter() -> None:
    assets = [
        _make_asset("MTR-S1", feeder_id="FDR-SOLO", transformer_id="TX-ALPHA"),
        _make_asset("MTR-S2", feeder_id="FDR-SOLO", transformer_id="TX-BETA"),
    ]
    raw = _rows_to_table(
        [
            _row(
                meter_serial="MTR-S1",
                raw_measured_at="2026-10-15T04:00:00Z",
                raw_value="0.0",
                status_word=0x08,
            ),
            _row(
                meter_serial="MTR-S2",
                raw_measured_at="2026-10-15T04:05:00Z",
                raw_value="0.0",
                voltage_v=0.0,
            ),
        ]
    )
    solo = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/solo.json",
            meter_assets=assets,
            outage_clustering_policy=OutageClusteringPolicy(feeder_cluster_threshold_meters=5),
        )
        .unwrap()
    )
    assert len(solo.outage_clusters) == 2
    assert all(c.severity is MeterEventSeverity.SINGLE_METER for c in solo.outage_clusters)
    by_serial = {c.affected_meter_serials[0]: c.transformer_id for c in solo.outage_clusters}
    assert by_serial == {"MTR-S1": "TX-ALPHA", "MTR-S2": "TX-BETA"}


@pytest.mark.unit
def test_feeder_outage_clusterer_filters_stale_events_outside_freshness_window() -> None:
    assets = [_make_asset("MTR-STALE", feeder_id="FDR-SOLO")]
    raw = _rows_to_table(
        [
            _row(
                meter_serial="MTR-STALE",
                raw_measured_at="2026-10-15T04:00:00Z",
                raw_value="0.0",
                status_word=0x08,
            )
        ]
    )
    stale = (
        PolarsPreVeeEngine()
        .evaluate(
            raw,
            context=_ctx(),
            bronze_uri="memory://integrena/bronze/zonos/stale.json",
            meter_assets=assets,
            outage_clustering_policy=OutageClusteringPolicy(freshness_window_minutes=30),
            now_utc=datetime(2026, 10, 15, 12, 0, tzinfo=UTC),
        )
        .unwrap()
    )
    assert stale.outage_clusters == ()


@pytest.mark.unit
def test_feeder_outage_clusterer_rejects_naive_now_utc() -> None:
    raw = _rows_to_table([_row(meter_serial="MTR-N", raw_measured_at="2026-10-15T04:00:00Z")])
    res = PolarsPreVeeEngine().evaluate(
        raw,
        context=_ctx(),
        bronze_uri="memory://integrena/bronze/zonos/naive.json",
        meter_assets=[_make_asset("MTR-N")],
        now_utc=datetime(2026, 10, 15, 12, 0),
    )
    assert res.is_err
    assert res.unwrap_err().code == "NAIVE_TIMESTAMP"


@pytest.mark.unit
def test_register_rollover_pure_helpers_return_result_values() -> None:
    assert register_modulus(5).unwrap() == Decimal("100000")
    assert compute_register_delta(
        previous_reading=Decimal("99998"), current_reading=Decimal("3"), register_digits=5
    ).unwrap().delta == Decimal("5")
    assert (
        compute_register_delta(
            previous_reading=Decimal("100"), current_reading=Decimal("150"), register_digits=5
        )
        .unwrap()
        .rolled_over
        is False
    )
    assert (
        compute_register_delta(
            previous_reading=Decimal("80000"), current_reading=Decimal("70000"), register_digits=5
        )
        .unwrap()
        .is_negative_anomaly
        is True
    )
    invalid = register_modulus(3)
    assert invalid.is_err
    assert invalid.unwrap_err().code == "INVALID_REGISTER_DIGITS"
