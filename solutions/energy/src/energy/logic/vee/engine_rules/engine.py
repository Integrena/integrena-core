"""Pure vectorized Polars/PyArrow Pre-VEE engine (zero Python row loops, Zero-Loss Proof)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from decimal import Decimal

import polars as pl
import pyarrow as pa
import structlog

from energy.entities.models import (
    HesVendor,
    MeterAssetVeeSnapshot,
    ObisMappingRegistry,
    ProfileType,
    QualityFlag,
    QuarantineReasonCode,
    ReadingKind,
)
from energy.logic.vee.engine_rules.outage_cluster import FeederOutageClusterer
from energy.logic.vee.engine_rules.policy import (
    BatchAccountingCounts,
    OutageClusteringPolicy,
    PreVeeResult,
    VeePolicy,
)
from energy.logic.vee.engine_rules.rollover import (
    MAX_REGISTER_DIGITS,
    MIN_REGISTER_DIGITS,
)
from energy.logic.vee.engine_rules.timezone_dst import resolve_timestamps_polars
from energy.logic.vee.ports.storage import BatchIngestContext
from energy.logic.vee.schemas.arrow_schemas import (
    METER_ASSET_SNAPSHOT_SCHEMA,
    QUARANTINE_READINGS_SCHEMA,
    SILVER_READINGS_SCHEMA,
    empty_table,
    meter_assets_to_arrow_table,
)
from seedwork import DomainError, InternalError, Result, ValidationError

logger = structlog.get_logger(__name__)

# Unit conversion lookup table: (source_unit_lower, target_unit_lower) -> exact Decimal(38, 12) factor
_UNIT_CONVERSIONS: tuple[tuple[str, str, Decimal], ...] = (
    ("kwh", "kwh", Decimal("1")),
    ("wh", "kwh", Decimal("0.001")),
    ("mwh", "kwh", Decimal("1000")),
    ("kvah", "kvah", Decimal("1")),
    ("vah", "kvah", Decimal("0.001")),
    ("mvah", "kvah", Decimal("1000")),
    ("kvarh", "kvarh", Decimal("1")),
    ("varh", "kvarh", Decimal("0.001")),
    ("mvarh", "kvarh", Decimal("1000")),
    ("kw", "kw", Decimal("1")),
    ("w", "kw", Decimal("0.001")),
    ("mw", "kw", Decimal("1000")),
    ("kva", "kva", Decimal("1")),
    ("va", "kva", Decimal("0.001")),
    ("mva", "kva", Decimal("1000")),
    ("v", "v", Decimal("1")),
    ("kv", "v", Decimal("1000")),
    ("1", "1", Decimal("1")),
    ("pf", "1", Decimal("1")),
    ("min", "min", Decimal("1")),
    ("s", "min", Decimal("0.016666666667")),
    ("sec", "min", Decimal("0.016666666667")),
    ("h", "min", Decimal("60")),
)

_DEC_38_12 = pl.Decimal(38, 12)
_DEC_18_6_CEILING = Decimal("1000000000000.000000000000")
_DEC_ZERO = Decimal("0.000000000000")
_DEC_NEG_ONE = Decimal("-1.000000000000")
_DEC_POS_ONE = Decimal("1.000000000000")
_DEC_HALF = Decimal("0.500000000000")
_DEFAULT_MODULUS_DEC = Decimal("100000.000000000000")

_CUMULATIVE_PROFILES: tuple[str, ...] = (
    ProfileType.DAILY_BILLING.value,
    ProfileType.MONTHLY_BILLING.value,
)

_CUMULATIVE_ENERGY_KINDS: tuple[str, ...] = (
    ReadingKind.ACTIVE_ENERGY_IMPORT.value,
    ReadingKind.ACTIVE_ENERGY_EXPORT.value,
    ReadingKind.APPARENT_ENERGY_IMPORT.value,
)

_INTERVAL_SPIKE_KINDS: tuple[str, ...] = (
    ReadingKind.ACTIVE_ENERGY_IMPORT.value,
    ReadingKind.ACTIVE_ENERGY_EXPORT.value,
    ReadingKind.APPARENT_ENERGY_IMPORT.value,
    ReadingKind.REACTIVE_ENERGY_Q1_Q4.value,
)

_VALID_QUALITY_MAP: dict[str, str] = {q.value: q.value for q in QualityFlag}

_QUALITY_PRECEDENCE: dict[str, int] = {
    QualityFlag.VALIDATED.value: 5,
    QualityFlag.REGISTER_ROLLOVER_ADJUSTED.value: 5,
    QualityFlag.DST_AMBIGUOUS_RESOLVED.value: 4,
    QualityFlag.POWER_FAIL_PARTIAL.value: 3,
    QualityFlag.ESTIMATED.value: 2,
    QualityFlag.RAW_UNVALIDATED.value: 1,
}

_REASON_HINTS: dict[str, str] = {rc.value: rc.remediation_hint for rc in QuarantineReasonCode}

_QUARANTINE_POLARS_SCHEMA: dict[str, pl.DataType] = {
    "batch_id": pl.String(),
    "original_batch_id": pl.String(),
    "hes_vendor": pl.String(),
    "hes_endpoint_key": pl.String(),
    "bronze_uri": pl.String(),
    "row_index": pl.Int64(),
    "meter_serial": pl.String(),
    "service_point_id": pl.String(),
    "profile_type": pl.String(),
    "obis_code": pl.String(),
    "raw_captured_at": pl.String(),
    "raw_measured_at": pl.String(),
    "interval_minutes": pl.Int32(),
    "raw_value": pl.String(),
    "unit": pl.String(),
    "revision": pl.Int32(),
    "status_word": pl.Int64(),
    "reading_reason": pl.Int32(),
    "data_source": pl.Int32(),
    "voltage_v": pl.Float64(),
    "vendor_quality_flag": pl.String(),
    "reason_code": pl.String(),
    "reason_detail": pl.String(),
    "remediation_hint": pl.String(),
    "raw_byte_offset": pl.Int64(),
    "raw_byte_length": pl.Int32(),
    "quarantined_at_utc": pl.Datetime("us", "UTC"),
}


def _build_obis_lookup_df(registry: ObisMappingRegistry) -> pl.DataFrame:
    """Materialize the Open-Closed ObisMappingRegistry into a compact Polars join DataFrame."""
    entries = registry.all_mappings()
    if not entries:
        return pl.DataFrame(
            schema={
                "_obis_norm": pl.String,
                "_obis_canonical": pl.String,
                "_reading_kind": pl.String,
                "_target_unit": pl.String,
                "_tariff_tier": pl.Int32,
            }
        )
    return pl.DataFrame(
        {
            "_obis_norm": [e.obis_code for e in entries],
            "_obis_canonical": [e.obis_code for e in entries],
            "_reading_kind": [e.reading_kind.value for e in entries],
            "_target_unit": [e.unit for e in entries],
            "_tariff_tier": [e.tariff_tier for e in entries],
        },
        schema={
            "_obis_norm": pl.String,
            "_obis_canonical": pl.String,
            "_reading_kind": pl.String,
            "_target_unit": pl.String,
            "_tariff_tier": pl.Int32,
        },
    )


def _build_unit_lookup_df(*, enable_unit_normalization: bool) -> pl.DataFrame:
    rows = (
        _UNIT_CONVERSIONS
        if enable_unit_normalization
        else tuple(entry for entry in _UNIT_CONVERSIONS if entry[0] == entry[1])
    )
    return pl.DataFrame(
        {
            "_unit_lower": [r[0] for r in rows],
            "_target_unit_lower": [r[1] for r in rows],
            "_unit_factor": [r[2] for r in rows],
        },
        schema={
            "_unit_lower": pl.String,
            "_target_unit_lower": pl.String,
            "_unit_factor": _DEC_38_12,
        },
    )


def _build_modulus_lookup_df() -> pl.DataFrame:
    digits = list(range(MIN_REGISTER_DIGITS, MAX_REGISTER_DIGITS + 1))
    return pl.DataFrame(
        {
            "_reg_digits": digits,
            "_dial_modulus": [Decimal(10) ** d for d in digits],
        },
        schema={
            "_reg_digits": pl.Int32,
            "_dial_modulus": _DEC_38_12,
        },
    )


def _to_quarantine_frame(
    bad_df: pl.DataFrame,
    *,
    batch_id: str,
    original_batch_id: str | None,
    hes_vendor: str,
    hes_endpoint_key: str,
    default_bronze_uri: str,
    now_utc: datetime,
    reason_col: str,
    detail_col: str,
) -> pl.DataFrame:
    if bad_df.is_empty():
        return pl.DataFrame(schema=_QUARANTINE_POLARS_SCHEMA)

    bronze_expr = (
        pl.col("_row_bronze_uri").fill_null(default_bronze_uri)
        if "_row_bronze_uri" in bad_df.columns
        else pl.lit(default_bronze_uri, dtype=pl.String)
    )
    orig_batch_expr = (
        pl.col("_row_original_batch_id").fill_null(original_batch_id)
        if "_row_original_batch_id" in bad_df.columns
        else pl.lit(original_batch_id, dtype=pl.String)
    )
    return bad_df.select(
        pl.lit(batch_id, dtype=pl.String).alias("batch_id"),
        orig_batch_expr.cast(pl.String).alias("original_batch_id"),
        pl.lit(hes_vendor, dtype=pl.String).alias("hes_vendor"),
        pl.lit(hes_endpoint_key, dtype=pl.String).alias("hes_endpoint_key"),
        bronze_expr.cast(pl.String).alias("bronze_uri"),
        pl.col("row_index").cast(pl.Int64),
        pl.col("meter_serial").cast(pl.String),
        pl.col("service_point_id").cast(pl.String),
        pl.col("profile_type").cast(pl.String),
        pl.col("obis_code").cast(pl.String),
        pl.col("raw_captured_at").cast(pl.String),
        pl.col("raw_measured_at").cast(pl.String),
        pl.col("interval_minutes").cast(pl.Int32),
        pl.col("raw_value").cast(pl.String),
        pl.col("unit").cast(pl.String),
        pl.col("revision").cast(pl.Int32),
        pl.col("status_word").cast(pl.Int64),
        pl.col("reading_reason").cast(pl.Int32),
        pl.col("data_source").cast(pl.Int32),
        pl.col("voltage_v").cast(pl.Float64),
        pl.col("vendor_quality_flag").cast(pl.String),
        pl.col(reason_col).cast(pl.String).alias("reason_code"),
        pl.col(detail_col).cast(pl.String).alias("reason_detail"),
        pl.col(reason_col)
        .replace_strict(
            _REASON_HINTS, default=QuarantineReasonCode.MALFORMED_RECORD_SCHEMA.remediation_hint
        )
        .cast(pl.String)
        .alias("remediation_hint"),
        pl.col("raw_byte_offset").cast(pl.Int64),
        pl.col("raw_byte_length").cast(pl.Int32),
        pl.lit(now_utc, dtype=pl.Datetime("us", "UTC")).alias("quarantined_at_utc"),
    )


def _compute_rollover_columns(
    frame: pl.DataFrame,
    *,
    is_cum_energy: pl.Expr,
) -> pl.DataFrame:
    """Compute exact Decimal(38, 12) cumulative rollover deltas partitioned by serial+profile+OBIS."""
    ordered = frame.sort(
        ["_serial_clean", "profile_type", "_obis_canonical", "_meas_utc", "row_index"]
    )
    with_prev = ordered.with_columns(
        pl.when(is_cum_energy)
        .then(
            pl.col("_raw_dial_dec")
            .cast(_DEC_38_12)
            .shift(1)
            .over(["_serial_clean", "profile_type", "_obis_canonical"])
        )
        .otherwise(None)
        .alias("_prev_raw_dial"),
    )
    curr_raw = pl.col("_raw_dial_dec").cast(_DEC_38_12)
    prev_raw = pl.col("_prev_raw_dial")
    mod = pl.col("_dial_modulus")
    zero_lit = pl.lit(_DEC_ZERO, dtype=_DEC_38_12)
    half_lit = pl.lit(_DEC_HALF, dtype=_DEC_38_12)
    scale = pl.col("_unit_factor") * pl.col("_multiplier").cast(_DEC_38_12)

    is_drop = is_cum_energy & prev_raw.is_not_null() & (curr_raw < prev_raw)
    wrapped_raw_delta = (mod - prev_raw) + curr_raw
    is_valid_rollover = (
        is_drop
        & (prev_raw >= zero_lit)
        & (curr_raw >= zero_lit)
        & (prev_raw < mod)
        & (curr_raw < mod)
        & (wrapped_raw_delta <= (mod * half_lit))
    )
    is_tamper_anomaly = is_drop & (~is_valid_rollover)

    return with_prev.with_columns(
        is_valid_rollover.alias("_rolled_over"),
        is_tamper_anomaly.alias("_tamper_anomaly"),
        pl.when(is_cum_energy & prev_raw.is_not_null() & (curr_raw >= prev_raw))
        .then((curr_raw - prev_raw) * scale)
        .when(is_valid_rollover)
        .then(wrapped_raw_delta * scale)
        .otherwise(None)
        .alias("_consumption_delta_dec"),
    )


class PolarsPreVeeEngine:
    """Vectorized Polars Pre-VEE engine (zero Python row loops) with Quarantine-and-Continue."""

    def __init__(
        self,
        *,
        obis_registry: ObisMappingRegistry | None = None,
        vee_policy: VeePolicy | None = None,
        outage_clustering_policy: OutageClusteringPolicy | None = None,
    ) -> None:
        self._obis_registry = obis_registry or ObisMappingRegistry.with_defaults()
        self._vee_policy = vee_policy or VeePolicy()
        self._outage_clustering_policy = outage_clustering_policy or OutageClusteringPolicy()
        self._outage_clusterer = FeederOutageClusterer(self._outage_clustering_policy)

    def evaluate(
        self,
        raw_table: pa.Table,
        *,
        context: BatchIngestContext,
        bronze_uri: str,
        meter_assets: Sequence[MeterAssetVeeSnapshot] | pa.Table,
        vee_policy: VeePolicy | None = None,
        outage_clustering_policy: OutageClusteringPolicy | None = None,
        now_utc: datetime | None = None,
        row_bronze_uris: pl.Series | None = None,
        row_original_batch_ids: pl.Series | None = None,
    ) -> Result[PreVeeResult, DomainError]:
        """Vectorized Pre-VEE evaluation accepting either a compact Arrow asset table or Sequence."""
        effective_vee = vee_policy or self._vee_policy
        effective_clustering = outage_clustering_policy or self._outage_clustering_policy
        if now_utc is not None and (now_utc.tzinfo is None or now_utc.utcoffset() is None):
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="now_utc must be timezone-aware UTC.",
                    remediation_hint="Attach explicit UTC timezone info when invoking PolarsPreVeeEngine.",
                )
            )
        timestamp_now = (now_utc or datetime.now(UTC)).astimezone(UTC)
        hes_vendor_str = (
            context.hes_vendor.value
            if isinstance(context.hes_vendor, HesVendor)
            else str(context.hes_vendor)
        )

        raw_row_count = raw_table.num_rows
        if raw_row_count == 0:
            return Result.ok(
                PreVeeResult(
                    silver_table=empty_table(SILVER_READINGS_SCHEMA),
                    quarantine_table=empty_table(QUARANTINE_READINGS_SCHEMA),
                    counts=BatchAccountingCounts(
                        raw_row_count=0,
                        valid_row_count=0,
                        quarantined_row_count=0,
                        duplicate_row_count=0,
                    ),
                    outage_clusters=(),
                    rollover_adjusted_count=0,
                )
            )

        raw_df_obj = pl.from_arrow(raw_table)
        if not isinstance(raw_df_obj, pl.DataFrame):
            return Result.fail(
                ValidationError(
                    code="INVALID_RAW_TABLE",
                    message="Expected PyArrow Table convertible to Polars DataFrame.",
                    remediation_hint="Ensure vendor parser emits RAW_PARSED_SCHEMA RecordBatches.",
                )
            )
        raw_df = raw_df_obj

        if row_bronze_uris is not None:
            raw_df = raw_df.with_columns(row_bronze_uris.alias("_row_bronze_uri"))
        if row_original_batch_ids is not None:
            raw_df = raw_df.with_columns(row_original_batch_ids.alias("_row_original_batch_id"))

        assets_arrow = (
            meter_assets
            if isinstance(meter_assets, pa.Table)
            else meter_assets_to_arrow_table(meter_assets)
        )
        assets_df_obj = pl.from_arrow(
            assets_arrow if assets_arrow.num_rows > 0 else empty_table(METER_ASSET_SNAPSHOT_SCHEMA)
        )
        if not isinstance(assets_df_obj, pl.DataFrame):
            return Result.fail(
                ValidationError(
                    code="INVALID_ASSET_SNAPSHOT",
                    message="Expected MeterAsset snapshot convertible to Polars DataFrame.",
                    remediation_hint="Ensure MeterAssetSnapshotPort emits METER_ASSET_SNAPSHOT_SCHEMA.",
                )
            )
        assets_df = assets_df_obj.sort(["meter_serial", "effective_from_utc"])

        quarantine_frames: list[pl.DataFrame] = []

        def _collect_quarantine(df_bad: pl.DataFrame, reason_col: str, detail_col: str) -> None:
            if not df_bad.is_empty():
                quarantine_frames.append(
                    _to_quarantine_frame(
                        df_bad,
                        batch_id=context.batch_id,
                        original_batch_id=context.original_batch_id,
                        hes_vendor=hes_vendor_str,
                        hes_endpoint_key=context.hes_endpoint_key,
                        default_bronze_uri=bronze_uri,
                        now_utc=timestamp_now,
                        reason_col=reason_col,
                        detail_col=detail_col,
                    )
                )

        # ------------------------------------------------------------------
        # Stage 1: Vectorized structural, OBIS, exact Decimal(18, 6) & unit validation
        # ------------------------------------------------------------------
        obis_df = _build_obis_lookup_df(self._obis_registry)
        unit_df = _build_unit_lookup_df(
            enable_unit_normalization=effective_vee.enable_unit_normalization
        )

        s1 = raw_df.with_columns(
            pl.col("meter_serial").str.strip_chars().alias("_serial_clean"),
            pl.when(pl.col("obis_code").is_not_null())
            .then(
                pl.when(pl.col("obis_code").str.strip_chars().str.contains(r"\*"))
                .then(pl.col("obis_code").str.strip_chars())
                .otherwise(pl.col("obis_code").str.strip_chars() + pl.lit("*255"))
            )
            .otherwise(None)
            .alias("_obis_norm"),
            pl.col("raw_value").str.strip_chars().alias("_val_clean"),
        )
        # Exact Decimal(18, 6) parse preserves all 18 billing digits; _val_f64 classifies overflow only
        s1 = s1.with_columns(
            pl.col("_val_clean").cast(pl.Float64, strict=False).alias("_val_f64"),
            pl.col("_val_clean").cast(pl.Decimal(18, 6), strict=False).alias("_raw_dial_dec"),
        ).with_columns(pl.col("_raw_dial_dec").is_not_null().alias("_val_valid"))

        s1 = (
            s1.join(obis_df, on="_obis_norm", how="left")
            .with_columns(
                pl.when(pl.col("unit").is_null() | (pl.col("unit").str.strip_chars() == ""))
                .then(pl.col("_target_unit").str.to_lowercase())
                .otherwise(pl.col("unit").str.strip_chars().str.to_lowercase())
                .alias("_unit_lower"),
                pl.col("_target_unit").str.to_lowercase().alias("_target_unit_lower"),
            )
            .join(unit_df, on=["_unit_lower", "_target_unit_lower"], how="left")
        )

        s1 = s1.with_columns(
            pl.when(pl.col("parse_error_code").is_not_null())
            .then(pl.col("parse_error_code"))
            .when(pl.col("_serial_clean").is_null() | (pl.col("_serial_clean") == ""))
            .then(pl.lit(QuarantineReasonCode.MALFORMED_RECORD_SCHEMA.value))
            .when(pl.col("revision") < 0)
            .then(pl.lit(QuarantineReasonCode.MALFORMED_RECORD_SCHEMA.value))
            .when(pl.col("_obis_canonical").is_null())
            .then(pl.lit(QuarantineReasonCode.UNSUPPORTED_UNIT_OR_OBIS.value))
            .when(~pl.col("_val_valid"))
            .then(
                pl.when(
                    pl.col("_val_f64").is_not_null()
                    & pl.col("_val_f64").is_finite()
                    & (pl.col("_val_f64").abs() >= 1e12)
                )
                .then(pl.lit(QuarantineReasonCode.IMPLAUSIBLE_SPIKE_THRESHOLD.value))
                .otherwise(pl.lit(QuarantineReasonCode.MALFORMED_RECORD_SCHEMA.value))
            )
            .when(pl.col("_unit_factor").is_null())
            .then(pl.lit(QuarantineReasonCode.UNSUPPORTED_UNIT_OR_OBIS.value))
            .otherwise(None)
            .alias("_err_code"),
            pl.when(pl.col("parse_error_code").is_not_null())
            .then(pl.col("parse_error_detail").fill_null("Malformed source record."))
            .when(pl.col("_serial_clean").is_null() | (pl.col("_serial_clean") == ""))
            .then(pl.lit("Row is missing meter_serial identifier."))
            .when(pl.col("revision") < 0)
            .then(pl.lit("Negative revision is invalid."))
            .when(pl.col("_obis_canonical").is_null())
            .then(pl.lit("OBIS register code is missing or unregistered."))
            .when(~pl.col("_val_valid"))
            .then(
                pl.when(
                    pl.col("_val_f64").is_not_null()
                    & pl.col("_val_f64").is_finite()
                    & (pl.col("_val_f64").abs() >= 1e12)
                )
                .then(pl.lit("Reading value overflows physical Decimal(18, 6) ceiling."))
                .otherwise(pl.lit("Missing, non-numeric, or non-finite reading value."))
            )
            .when(pl.col("_unit_factor").is_null())
            .then(pl.lit("Unsupported unit for registered OBIS code."))
            .otherwise(None)
            .alias("_err_detail"),
        )

        _collect_quarantine(
            s1.filter(pl.col("_err_code").is_not_null()), "_err_code", "_err_detail"
        )
        valid = s1.filter(pl.col("_err_code").is_null()).drop(["_err_code", "_err_detail"])

        if valid.is_empty():
            return self._finalize_result(
                silver_df=None,
                quarantine_frames=quarantine_frames,
                raw_row_count=raw_row_count,
                duplicate_row_count=0,
                rollover_adjusted_count=0,
                context=context,
                outage_clustering_policy=effective_clustering,
                now_utc=timestamp_now,
            )

        # ------------------------------------------------------------------
        # Stage 2: Asset existence probe, vectorized DST/UTC & SCD-2 join_asof
        # ------------------------------------------------------------------
        latest_tz_df = (
            assets_df.group_by("meter_serial")
            .agg(
                pl.col("iana_timezone").last().alias("_probe_tz"),
                pl.col("iana_timezone").n_unique().alias("_tz_count"),
            )
            .with_columns(pl.lit(True).alias("_asset_known"))
        )
        valid = valid.join(
            latest_tz_df,
            left_on="_serial_clean",
            right_on="meter_serial",
            how="left",
        )

        if effective_vee.require_known_meter_asset:
            unknown_asset_df = valid.filter(pl.col("_asset_known").is_null()).with_columns(
                pl.lit(QuarantineReasonCode.UNKNOWN_METER_ASSET.value).alias("_err_code"),
                pl.lit("Meter serial not found in Meter Asset Directory.").alias("_err_detail"),
            )
            _collect_quarantine(unknown_asset_df, "_err_code", "_err_detail")
            valid = valid.filter(pl.col("_asset_known").is_not_null())

        if valid.is_empty():
            return self._finalize_result(
                silver_df=None,
                quarantine_frames=quarantine_frames,
                raw_row_count=raw_row_count,
                duplicate_row_count=0,
                rollover_adjusted_count=0,
                context=context,
                outage_clustering_policy=effective_clustering,
                now_utc=timestamp_now,
            )

        valid = valid.with_columns(
            pl.col("_probe_tz").fill_null(context.default_iana_timezone).alias("_active_tz"),
            pl.coalesce(
                [
                    pl.when(pl.col("raw_captured_at").str.strip_chars() != "")
                    .then(pl.col("raw_captured_at"))
                    .otherwise(None),
                    pl.col("raw_measured_at"),
                ]
            ).alias("_cap_src"),
        )

        # Vectorized DST resolution for measured_at using _active_tz
        fold_keys = ("_serial_clean", "profile_type", "_obis_canonical", "revision")
        valid = resolve_timestamps_polars(
            valid,
            ts_col="raw_measured_at",
            tz_col="_active_tz",
            out_prefix="_meas",
            ambiguous_policy=effective_vee.dst_ambiguous_policy,
            fold_group_cols=fold_keys,
        )

        # Recover historical readings for meters that moved from non-DST -> DST timezone
        # before quarantining probe-TZ Spring-Forward / ambiguity errors.
        probe_errors = valid.filter(pl.col("_meas_err_code").is_not_null())
        probe_ok = valid.filter(pl.col("_meas_err_code").is_null()).drop(
            ["_meas_err_code", "_meas_err_detail"]
        )
        if not probe_errors.is_empty():
            recovered, still_bad = self._recover_cross_tz_probe_errors(
                probe_errors,
                assets_df=assets_df,
                vee_policy=effective_vee,
                fold_keys=fold_keys,
            )
            _collect_quarantine(still_bad, "_meas_err_code", "_meas_err_detail")
            if not recovered.is_empty():
                valid = pl.concat(
                    [probe_ok, recovered.select(probe_ok.columns)], how="vertical"
                ).sort("row_index")
            else:
                valid = probe_ok
        else:
            valid = probe_ok

        if valid.is_empty():
            return self._finalize_result(
                silver_df=None,
                quarantine_frames=quarantine_frames,
                raw_row_count=raw_row_count,
                duplicate_row_count=0,
                rollover_adjusted_count=0,
                context=context,
                outage_clustering_policy=effective_clustering,
                now_utc=timestamp_now,
            )

        # Vectorized SCD Type-2 range join via Polars join_asof (backward on effective_from_utc)
        valid = self._join_scd2_assets(
            valid,
            assets_df=assets_df,
            vee_policy=effective_vee,
            fold_keys=fold_keys,
        )

        if effective_vee.require_known_meter_asset:
            no_window_df = valid.filter(pl.col("_scd2_matched").is_null()).with_columns(
                pl.lit(QuarantineReasonCode.UNKNOWN_METER_ASSET.value).alias("_err_code"),
                pl.lit("No active MeterAsset SCD-2 version effective at reading timestamp.").alias(
                    "_err_detail"
                ),
            )
            _collect_quarantine(no_window_df, "_err_code", "_err_detail")
            valid = valid.filter(pl.col("_scd2_matched").is_not_null())

        if "_reswap_err_code" in valid.columns:
            _collect_quarantine(
                valid.filter(pl.col("_reswap_err_code").is_not_null()),
                "_reswap_err_code",
                "_reswap_err_detail",
            )
            valid = valid.filter(pl.col("_reswap_err_code").is_null()).drop(
                ["_reswap_err_code", "_reswap_err_detail"]
            )

        if valid.is_empty():
            return self._finalize_result(
                silver_df=None,
                quarantine_frames=quarantine_frames,
                raw_row_count=raw_row_count,
                duplicate_row_count=0,
                rollover_adjusted_count=0,
                context=context,
                outage_clustering_policy=effective_clustering,
                now_utc=timestamp_now,
            )

        # Vectorized DST resolution for captured_at using the FINAL effective timezone.
        # Include _meas_utc in fold_group_cols so multiple intervals uploaded in the same HES
        # poll at a naive Fall-Back captured_at timestamp are never falsely quarantined.
        valid = resolve_timestamps_polars(
            valid.sort("row_index"),
            ts_col="_cap_src",
            tz_col="_effective_tz",
            out_prefix="_cap",
            ambiguous_policy=effective_vee.dst_ambiguous_policy,
            fold_group_cols=(*fold_keys, "_meas_utc"),
        )
        _collect_quarantine(
            valid.filter(pl.col("_cap_err_code").is_not_null()),
            "_cap_err_code",
            "_cap_err_detail",
        )
        valid = valid.filter(pl.col("_cap_err_code").is_null()).drop(
            ["_cap_err_code", "_cap_err_detail"]
        )

        if valid.is_empty():
            return self._finalize_result(
                silver_df=None,
                quarantine_frames=quarantine_frames,
                raw_row_count=raw_row_count,
                duplicate_row_count=0,
                rollover_adjusted_count=0,
                context=context,
                outage_clustering_policy=effective_clustering,
                now_utc=timestamp_now,
            )

        # ------------------------------------------------------------------
        # Stage 3: Exact Decimal(38, 12) scaling, Solar DER / PF sign rules & interval ceiling
        # ------------------------------------------------------------------
        valid = (
            valid.with_columns(
                pl.col("_asset_multiplier")
                .fill_null(Decimal("1.000000"))
                .cast(pl.Decimal(18, 6))
                .alias("_multiplier"),
                pl.col("_asset_register_digits").fill_null(5).cast(pl.Int32).alias("_reg_digits"),
                pl.col("_asset_solar").fill_null(False).alias("_is_solar"),
            )
            .with_columns(
                (pl.col("_raw_dial_dec").cast(_DEC_38_12) * pl.col("_unit_factor")).alias(
                    "_unit_norm_dec"
                ),
            )
            .with_columns(
                (pl.col("_unit_norm_dec") * pl.col("_multiplier").cast(_DEC_38_12)).alias(
                    "_scaled_dec"
                ),
            )
        )

        ceiling_lit = pl.lit(_DEC_18_6_CEILING, dtype=_DEC_38_12)
        neg_one_lit = pl.lit(_DEC_NEG_ONE, dtype=_DEC_38_12)
        pos_one_lit = pl.lit(_DEC_POS_ONE, dtype=_DEC_38_12)
        zero_lit = pl.lit(_DEC_ZERO, dtype=_DEC_38_12)
        max_interval_lit = pl.lit(effective_vee.max_interval_value, dtype=_DEC_38_12)

        is_cumulative = pl.col("profile_type").is_in(_CUMULATIVE_PROFILES)
        is_pf = pl.col("_reading_kind") == ReadingKind.POWER_FACTOR.value
        is_solar_import = (
            pl.col("_reading_kind") == ReadingKind.ACTIVE_ENERGY_IMPORT.value
        ) & pl.col("_is_solar")

        overflow_expr = (
            pl.col("_scaled_dec").is_null()
            | pl.col("_unit_norm_dec").is_null()
            | (pl.col("_scaled_dec").abs() >= ceiling_lit)
            | (pl.col("_unit_norm_dec").abs() >= ceiling_lit)
        )

        valid = valid.with_columns(
            pl.when(overflow_expr)
            .then(pl.lit(QuarantineReasonCode.IMPLAUSIBLE_SPIKE_THRESHOLD.value))
            .when(
                is_pf
                & ((pl.col("_scaled_dec") < neg_one_lit) | (pl.col("_scaled_dec") > pos_one_lit))
            )
            .then(pl.lit(QuarantineReasonCode.IMPLAUSIBLE_SPIKE_THRESHOLD.value))
            .when((~is_pf) & (~is_solar_import) & (pl.col("_scaled_dec") < zero_lit))
            .then(pl.lit(QuarantineReasonCode.NEGATIVE_CONSUMPTION_VALUE.value))
            .when((~is_cumulative) & (pl.col("_scaled_dec").abs() > max_interval_lit))
            .then(pl.lit(QuarantineReasonCode.IMPLAUSIBLE_SPIKE_THRESHOLD.value))
            .otherwise(None)
            .alias("_err_code"),
            pl.when(overflow_expr)
            .then(pl.lit("Scaled reading value overflows Decimal(18, 6) physical ceiling."))
            .when(
                is_pf
                & ((pl.col("_scaled_dec") < neg_one_lit) | (pl.col("_scaled_dec") > pos_one_lit))
            )
            .then(pl.lit("Power factor outside physical [-1.0, +1.0] range."))
            .when((~is_pf) & (~is_solar_import) & (pl.col("_scaled_dec") < zero_lit))
            .then(pl.lit("Negative reading on unidirectional or unsigned register."))
            .when((~is_cumulative) & (pl.col("_scaled_dec").abs() > max_interval_lit))
            .then(
                pl.lit(
                    f"Interval reading exceeds physical ceiling ({effective_vee.max_interval_value})."
                )
            )
            .otherwise(None)
            .alias("_err_detail"),
        )

        _collect_quarantine(
            valid.filter(pl.col("_err_code").is_not_null()), "_err_code", "_err_detail"
        )
        valid = valid.filter(pl.col("_err_code").is_null()).drop(["_err_code", "_err_detail"])

        if valid.is_empty():
            return self._finalize_result(
                silver_df=None,
                quarantine_frames=quarantine_frames,
                raw_row_count=raw_row_count,
                duplicate_row_count=0,
                rollover_adjusted_count=0,
                context=context,
                outage_clustering_policy=effective_clustering,
                now_utc=timestamp_now,
            )

        # Normalize vendor_quality_flag against QualityFlag enum and preserve POWER_FAIL_PARTIAL
        # precedence over DST_AMBIGUOUS_RESOLVED (is_dst_transition=True still records DST).
        norm_vendor_quality = (
            pl.col("vendor_quality_flag")
            .str.strip_chars()
            .str.to_uppercase()
            .replace_strict(_VALID_QUALITY_MAP, default=QualityFlag.RAW_UNVALIDATED.value)
        )
        base_quality = (
            pl.when(
                pl.col("vendor_quality_flag").is_null()
                | (pl.col("vendor_quality_flag").str.strip_chars() == "")
            )
            .then(pl.lit(QualityFlag.VALIDATED.value))
            .otherwise(norm_vendor_quality)
        )
        valid = valid.with_columns(
            pl.when(
                pl.col("_meas_ambig_resolved")
                & (base_quality != QualityFlag.POWER_FAIL_PARTIAL.value)
            )
            .then(pl.lit(QualityFlag.DST_AMBIGUOUS_RESOLVED.value))
            .otherwise(base_quality)
            .alias("_quality_flag"),
        ).with_columns(
            pl.col("_quality_flag")
            .replace_strict(_QUALITY_PRECEDENCE, default=1)
            .cast(pl.Int32)
            .alias("_quality_rank")
        )

        # ------------------------------------------------------------------
        # Stage 4: Vectorized Revision + Quality-Precedence Deduplication FIRST!
        # Key: (meter_serial, profile_type, obis_code, measured_at_utc)
        # Winner: highest (revision, quality_rank, captured_at_utc, row_index)
        # ------------------------------------------------------------------
        before_dedup = valid.height
        valid = (
            valid.sort(
                by=["revision", "_quality_rank", "_cap_utc", "row_index"],
                descending=[True, True, True, True],
            )
            .unique(
                subset=["_serial_clean", "profile_type", "_obis_canonical", "_meas_utc"],
                keep="first",
                maintain_order=False,
            )
            .sort("row_index")
        )
        duplicate_row_count = before_dedup - valid.height

        # ------------------------------------------------------------------
        # Stage 5: Vectorized Rolling Median Spike Guard (INTERVAL_LOAD energy only, post-dedup!)
        # ------------------------------------------------------------------
        if effective_vee.median_spike_multiplier is not None and not valid.is_empty():
            spike_mult = float(effective_vee.median_spike_multiplier)
            min_med = float(effective_vee.min_median_for_spike_check)
            is_spike_candidate = (
                pl.col("profile_type") == ProfileType.INTERVAL_LOAD.value
            ) & pl.col("_reading_kind").is_in(_INTERVAL_SPIKE_KINDS)
            scaled_abs_f64 = pl.col("_scaled_dec").cast(pl.Float64).abs()
            valid = (
                valid.with_columns(
                    pl.when(is_spike_candidate & (scaled_abs_f64 > 0.0))
                    .then(scaled_abs_f64)
                    .otherwise(None)
                    .alias("_baseline_sample")
                )
                .with_columns(
                    pl.col("_baseline_sample")
                    .median()
                    .over(["_serial_clean", "profile_type", "_obis_canonical"])
                    .alias("_grp_median"),
                    pl.col("_baseline_sample")
                    .count()
                    .over(["_serial_clean", "profile_type", "_obis_canonical"])
                    .alias("_grp_cnt"),
                )
                .with_columns(
                    (
                        is_spike_candidate
                        & (pl.col("_grp_cnt") >= 3)
                        & pl.col("_grp_median").is_not_null()
                        & (pl.col("_grp_median") >= min_med)
                        & (scaled_abs_f64 > (pl.col("_grp_median") * spike_mult))
                    ).alias("_is_spike")
                )
            )

            spike_bad = valid.filter(pl.col("_is_spike")).with_columns(
                pl.lit(QuarantineReasonCode.IMPLAUSIBLE_SPIKE_THRESHOLD.value).alias("_err_code"),
                pl.lit(
                    f"Interval reading exceeds {effective_vee.median_spike_multiplier}x device median."
                ).alias("_err_detail"),
            )
            _collect_quarantine(spike_bad, "_err_code", "_err_detail")
            valid = valid.filter(~pl.col("_is_spike")).drop(
                ["_baseline_sample", "_grp_median", "_grp_cnt", "_is_spike"]
            )

        if valid.is_empty():
            return self._finalize_result(
                silver_df=None,
                quarantine_frames=quarantine_frames,
                raw_row_count=raw_row_count,
                duplicate_row_count=duplicate_row_count,
                rollover_adjusted_count=0,
                context=context,
                outage_clustering_policy=effective_clustering,
                now_utc=timestamp_now,
            )

        # ------------------------------------------------------------------
        # Stage 6: Exact Decimal(38, 12) Cumulative Register Rollover on UNSCALED raw dial
        # Partitioned strictly by (meter_serial, profile_type, obis_code)
        # ------------------------------------------------------------------
        rollover_adjusted_count = 0
        if effective_vee.enable_rollover_adjustment:
            modulus_df = _build_modulus_lookup_df()
            valid = valid.join(modulus_df, on="_reg_digits", how="left").with_columns(
                pl.col("_dial_modulus")
                .fill_null(pl.lit(_DEFAULT_MODULUS_DEC, dtype=_DEC_38_12))
                .alias("_dial_modulus")
            )
            is_cum_energy = pl.col("profile_type").is_in(_CUMULATIVE_PROFILES) & pl.col(
                "_reading_kind"
            ).is_in(_CUMULATIVE_ENERGY_KINDS)

            valid = _compute_rollover_columns(valid, is_cum_energy=is_cum_energy)
            tamper_bad = valid.filter(pl.col("_tamper_anomaly")).with_columns(
                pl.lit(QuarantineReasonCode.NEGATIVE_CONSUMPTION_VALUE.value).alias("_err_code"),
                pl.lit(
                    "Cumulative register dial decreased backwards beyond rollover tolerance."
                ).alias("_err_detail"),
            )
            _collect_quarantine(tamper_bad, "_err_code", "_err_detail")
            had_tamper = not tamper_bad.is_empty()
            valid = valid.filter(~pl.col("_tamper_anomaly"))

            # If any tamper row was removed, recompute deltas cleanly on the surviving valid series
            # so row i+1 is differenced against row i-1 rather than the quarantined tamper value.
            if had_tamper and not valid.is_empty():
                valid = _compute_rollover_columns(
                    valid.drop(
                        [
                            "_prev_raw_dial",
                            "_rolled_over",
                            "_tamper_anomaly",
                            "_consumption_delta_dec",
                        ]
                    ),
                    is_cum_energy=is_cum_energy,
                )

            # Guard consumption_delta against Decimal(18, 6) overflow before final cast
            delta_overflow_mask = pl.col("_consumption_delta_dec").is_not_null() & (
                pl.col("_consumption_delta_dec").abs() >= ceiling_lit
            )
            delta_overflow_bad = valid.filter(delta_overflow_mask).with_columns(
                pl.lit(QuarantineReasonCode.IMPLAUSIBLE_SPIKE_THRESHOLD.value).alias("_err_code"),
                pl.lit(
                    "Computed consumption_delta overflows Decimal(18, 6) physical ceiling."
                ).alias("_err_detail"),
            )
            _collect_quarantine(delta_overflow_bad, "_err_code", "_err_detail")
            valid = valid.filter(~delta_overflow_mask)

            rollover_adjusted_count = (
                int(valid.get_column("_rolled_over").sum()) if not valid.is_empty() else 0
            )
            valid = valid.with_columns(
                pl.when(pl.col("_rolled_over"))
                .then(pl.lit(QualityFlag.REGISTER_ROLLOVER_ADJUSTED.value))
                .otherwise(pl.col("_quality_flag"))
                .alias("_quality_flag")
            ).drop(["_prev_raw_dial", "_dial_modulus", "_rolled_over", "_tamper_anomaly"])
        else:
            valid = valid.with_columns(
                pl.lit(None, dtype=_DEC_38_12).alias("_consumption_delta_dec")
            )

        if valid.is_empty():
            return self._finalize_result(
                silver_df=None,
                quarantine_frames=quarantine_frames,
                raw_row_count=raw_row_count,
                duplicate_row_count=duplicate_row_count,
                rollover_adjusted_count=rollover_adjusted_count,
                context=context,
                outage_clustering_policy=effective_clustering,
                now_utc=timestamp_now,
            )

        # ------------------------------------------------------------------
        # Stage 7: Project exact SILVER_READINGS_SCHEMA & finalize Zero-Loss Proof
        # ------------------------------------------------------------------
        valid = valid.sort("row_index")
        orig_batch_expr = (
            pl.col("_row_original_batch_id").fill_null(context.original_batch_id)
            if "_row_original_batch_id" in valid.columns
            else pl.lit(context.original_batch_id, dtype=pl.String)
        )
        silver_df = valid.select(
            pl.col("_serial_clean").cast(pl.String).alias("meter_serial"),
            pl.coalesce([pl.col("_asset_sp_id"), pl.col("service_point_id")])
            .cast(pl.String)
            .alias("service_point_id"),
            pl.col("_asset_premise_id").cast(pl.String).alias("premise_id"),
            pl.col("_asset_feeder_id").cast(pl.String).alias("feeder_id"),
            pl.col("_asset_transformer_id").cast(pl.String).alias("transformer_id"),
            pl.col("profile_type").cast(pl.String),
            pl.col("_obis_canonical").cast(pl.String).alias("obis_code"),
            pl.col("_reading_kind").cast(pl.String).alias("reading_kind"),
            pl.col("_tariff_tier").cast(pl.Int32).alias("tariff_tier"),
            pl.col("_cap_utc").alias("captured_at_utc"),
            pl.col("_meas_utc").alias("measured_at_utc"),
            pl.when(pl.col("interval_minutes").is_not_null() & (pl.col("interval_minutes") > 0))
            .then(pl.col("_meas_utc") - pl.duration(minutes=pl.col("interval_minutes")))
            .otherwise(None)
            .alias("interval_start_utc"),
            pl.col("_meas_local_iso").cast(pl.String).alias("local_timestamp"),
            pl.col("_meas_is_dst").cast(pl.Boolean).alias("is_dst_transition"),
            pl.col("_scaled_dec").round(6).cast(pl.Decimal(18, 6)).alias("value"),
            pl.col("_unit_norm_dec").round(6).cast(pl.Decimal(18, 6)).alias("raw_value"),
            pl.col("_consumption_delta_dec")
            .round(6)
            .cast(pl.Decimal(18, 6))
            .alias("consumption_delta"),
            pl.col("_multiplier").cast(pl.Decimal(18, 6)).alias("multiplier"),
            pl.col("_target_unit").cast(pl.String).alias("unit"),
            pl.col("revision").cast(pl.Int32),
            pl.col("status_word").cast(pl.Int64),
            pl.col("reading_reason").cast(pl.Int32),
            pl.col("data_source").cast(pl.Int32),
            pl.col("voltage_v").cast(pl.Float64),
            pl.col("_quality_flag").cast(pl.String).alias("quality_flag"),
            pl.lit(hes_vendor_str, dtype=pl.String).alias("source_hes"),
            pl.lit(context.batch_id, dtype=pl.String).alias("source_batch_id"),
            orig_batch_expr.cast(pl.String).alias("original_batch_id"),
            pl.col("raw_byte_offset").cast(pl.Int64),
            pl.col("raw_byte_length").cast(pl.Int32),
        )

        return self._finalize_result(
            silver_df=silver_df,
            quarantine_frames=quarantine_frames,
            raw_row_count=raw_row_count,
            duplicate_row_count=duplicate_row_count,
            rollover_adjusted_count=rollover_adjusted_count,
            context=context,
            outage_clustering_policy=effective_clustering,
            now_utc=timestamp_now,
        )

    @staticmethod
    def _recover_cross_tz_probe_errors(
        probe_errors: pl.DataFrame,
        *,
        assets_df: pl.DataFrame,
        vee_policy: VeePolicy,
        fold_keys: tuple[str, ...],
    ) -> tuple[pl.DataFrame, pl.DataFrame]:
        """Recover readings that failed under latest probe_tz because an older SCD-2 version used a different TZ."""
        multi_tz = probe_errors.filter(pl.col("_tz_count").fill_null(0) > 1)
        if multi_tz.is_empty() or assets_df.is_empty():
            return probe_errors.head(0).drop(["_meas_err_code", "_meas_err_detail"]), probe_errors

        single_tz_bad = probe_errors.filter(pl.col("_tz_count").fill_null(0) <= 1)
        right = assets_df.select(
            pl.col("meter_serial").alias("_asset_serial"),
            pl.col("iana_timezone").alias("_hist_tz"),
            pl.col("effective_from_utc").alias("_eff_from"),
            pl.col("effective_to_utc").alias("_eff_to"),
        ).sort(["_asset_serial", "_eff_from"])

        candidate_tzs: list[str] = [
            str(v)
            for v in assets_df.filter(
                pl.col("meter_serial").is_in(
                    multi_tz.get_column("_serial_clean").unique().to_list()
                )
            )
            .get_column("iana_timezone")
            .unique()
            .to_list()
        ]

        remaining = multi_tz
        recovered_parts: list[pl.DataFrame] = []
        base_cols = [
            c for c in probe_errors.columns if c not in ("_meas_err_code", "_meas_err_detail")
        ]

        for cand_tz in candidate_tzs:
            if remaining.is_empty():
                break
            to_try = remaining.filter(pl.col("_active_tz") != cand_tz)
            if to_try.is_empty():
                continue
            re_in = (
                to_try.drop(
                    [
                        "_meas_utc",
                        "_meas_local_iso",
                        "_meas_is_dst",
                        "_meas_ambig_resolved",
                        "_meas_err_code",
                        "_meas_err_detail",
                    ]
                )
                .sort("row_index")
                .with_columns(pl.lit(cand_tz, dtype=pl.String).alias("_active_tz"))
            )
            resolved = resolve_timestamps_polars(
                re_in,
                ts_col="raw_measured_at",
                tz_col="_active_tz",
                out_prefix="_meas",
                ambiguous_policy=vee_policy.dst_ambiguous_policy,
                fold_group_cols=fold_keys,
            )
            resolved_ok = resolved.filter(pl.col("_meas_err_code").is_null()).drop(
                ["_meas_err_code", "_meas_err_detail"]
            )
            if resolved_ok.is_empty():
                continue
            matched = (
                resolved_ok.sort(["_serial_clean", "_meas_utc"])
                .join_asof(
                    right,
                    left_on="_meas_utc",
                    right_on="_eff_from",
                    by_left="_serial_clean",
                    by_right="_asset_serial",
                    strategy="backward",
                    check_sortedness=False,
                )
                .filter(
                    pl.col("_eff_from").is_not_null()
                    & (pl.col("_eff_to").is_null() | (pl.col("_meas_utc") < pl.col("_eff_to")))
                    & (pl.col("_hist_tz") == cand_tz)
                )
                .select(base_cols)
            )
            if not matched.is_empty():
                recovered_parts.append(matched)
                matched_ids = matched.get_column("row_index").to_list()
                remaining = remaining.filter(~pl.col("row_index").is_in(matched_ids))

        recovered_df = (
            pl.concat(recovered_parts, how="vertical")
            if recovered_parts
            else probe_errors.head(0).select(base_cols)
        )
        still_bad = pl.concat([single_tz_bad, remaining], how="vertical")
        return recovered_df, still_bad

    @staticmethod
    def _join_scd2_assets(
        valid: pl.DataFrame,
        *,
        assets_df: pl.DataFrame,
        vee_policy: VeePolicy,
        fold_keys: tuple[str, ...],
    ) -> pl.DataFrame:
        """Vectorized SCD Type-2 join_asof with clean single-pass re-resolution for cross-TZ swaps."""
        if assets_df.is_empty():
            return valid.with_columns(
                pl.lit(None, dtype=pl.Boolean).alias("_scd2_matched"),
                pl.lit(None, dtype=pl.String).alias("_asset_sp_id"),
                pl.lit(None, dtype=pl.String).alias("_asset_premise_id"),
                pl.lit(None, dtype=pl.String).alias("_asset_feeder_id"),
                pl.lit(None, dtype=pl.String).alias("_asset_transformer_id"),
                pl.lit(None, dtype=pl.Decimal(18, 6)).alias("_asset_multiplier"),
                pl.lit(None, dtype=pl.Int32).alias("_asset_register_digits"),
                pl.lit(None, dtype=pl.Boolean).alias("_asset_solar"),
                pl.col("_active_tz").alias("_effective_tz"),
            )

        right = assets_df.rename(
            {
                "meter_serial": "_asset_serial",
                "service_point_id": "_asset_sp_id",
                "premise_id": "_asset_premise_id",
                "feeder_id": "_asset_feeder_id",
                "transformer_id": "_asset_transformer_id",
                "iana_timezone": "_asset_tz",
                "multiplier": "_asset_multiplier",
                "register_digits": "_asset_register_digits",
                "is_solar_bidirectional": "_asset_solar",
                "effective_from_utc": "_eff_from",
                "effective_to_utc": "_eff_to",
            }
        ).sort(["_asset_serial", "_eff_from"])

        def _asof_join(frame: pl.DataFrame) -> pl.DataFrame:
            joined = (
                frame.sort(["_serial_clean", "_meas_utc"])
                .join_asof(
                    right,
                    left_on="_meas_utc",
                    right_on="_eff_from",
                    by_left="_serial_clean",
                    by_right="_asset_serial",
                    strategy="backward",
                    check_sortedness=False,
                )
                .with_columns(
                    (
                        pl.col("_eff_from").is_not_null()
                        & (pl.col("_eff_to").is_null() | (pl.col("_meas_utc") < pl.col("_eff_to")))
                    ).alias("_in_window")
                )
            )
            return joined.with_columns(
                pl.when(pl.col("_in_window"))
                .then(pl.lit(True))
                .otherwise(None)
                .alias("_scd2_matched"),
                pl.when(pl.col("_in_window"))
                .then(pl.col("_asset_sp_id"))
                .otherwise(None)
                .alias("_asset_sp_id"),
                pl.when(pl.col("_in_window"))
                .then(pl.col("_asset_premise_id"))
                .otherwise(None)
                .alias("_asset_premise_id"),
                pl.when(pl.col("_in_window"))
                .then(pl.col("_asset_feeder_id"))
                .otherwise(None)
                .alias("_asset_feeder_id"),
                pl.when(pl.col("_in_window"))
                .then(pl.col("_asset_transformer_id"))
                .otherwise(None)
                .alias("_asset_transformer_id"),
                pl.when(pl.col("_in_window"))
                .then(pl.col("_asset_multiplier"))
                .otherwise(None)
                .alias("_asset_multiplier"),
                pl.when(pl.col("_in_window"))
                .then(pl.col("_asset_register_digits"))
                .otherwise(None)
                .alias("_asset_register_digits"),
                pl.when(pl.col("_in_window"))
                .then(pl.col("_asset_solar"))
                .otherwise(None)
                .alias("_asset_solar"),
                pl.when(pl.col("_in_window"))
                .then(pl.col("_asset_tz"))
                .otherwise(pl.col("_active_tz"))
                .alias("_effective_tz"),
            ).drop(["_eff_from", "_eff_to", "_in_window", "_asset_tz"])

        joined = _asof_join(valid)

        tz_changed_mask = pl.col("_scd2_matched").is_not_null() & (
            pl.col("_effective_tz") != pl.col("_active_tz")
        )
        changed = joined.filter(tz_changed_mask)
        if changed.is_empty():
            return joined

        unchanged = joined.filter(~tz_changed_mask).with_columns(
            pl.lit(None, dtype=pl.String).alias("_reswap_err_code"),
            pl.lit(None, dtype=pl.String).alias("_reswap_err_detail"),
        )
        # Restore deterministic row_index order BEFORE re-resolving monotonic Fall-Back folds
        re_input = (
            changed.sort("row_index")
            .drop(
                [
                    "_meas_utc",
                    "_meas_local_iso",
                    "_meas_is_dst",
                    "_meas_ambig_resolved",
                    "_scd2_matched",
                    "_asset_sp_id",
                    "_asset_premise_id",
                    "_asset_feeder_id",
                    "_asset_transformer_id",
                    "_asset_multiplier",
                    "_asset_register_digits",
                    "_asset_solar",
                ]
            )
            .with_columns(pl.col("_effective_tz").alias("_active_tz"))
        )

        re_resolved = resolve_timestamps_polars(
            re_input,
            ts_col="raw_measured_at",
            tz_col="_active_tz",
            out_prefix="_meas",
            ambiguous_policy=vee_policy.dst_ambiguous_policy,
            fold_group_cols=fold_keys,
        )
        re_err = (
            re_resolved.filter(pl.col("_meas_err_code").is_not_null())
            .with_columns(
                pl.col("_meas_err_code").alias("_reswap_err_code"),
                pl.col("_meas_err_detail").alias("_reswap_err_detail"),
                pl.lit(None, dtype=pl.Boolean).alias("_scd2_matched"),
                pl.lit(None, dtype=pl.String).alias("_asset_sp_id"),
                pl.lit(None, dtype=pl.String).alias("_asset_premise_id"),
                pl.lit(None, dtype=pl.String).alias("_asset_feeder_id"),
                pl.lit(None, dtype=pl.String).alias("_asset_transformer_id"),
                pl.lit(None, dtype=pl.Decimal(18, 6)).alias("_asset_multiplier"),
                pl.lit(None, dtype=pl.Int32).alias("_asset_register_digits"),
                pl.lit(None, dtype=pl.Boolean).alias("_asset_solar"),
            )
            .drop(["_meas_err_code", "_meas_err_detail"])
        )

        re_ok = re_resolved.filter(pl.col("_meas_err_code").is_null()).drop(
            ["_meas_err_code", "_meas_err_detail", "_effective_tz"]
        )
        re_joined = _asof_join(re_ok).with_columns(
            pl.lit(None, dtype=pl.String).alias("_reswap_err_code"),
            pl.lit(None, dtype=pl.String).alias("_reswap_err_detail"),
        )
        return pl.concat(
            [unchanged, re_joined.select(unchanged.columns), re_err.select(unchanged.columns)],
            how="vertical",
        )

    def _finalize_result(
        self,
        *,
        silver_df: pl.DataFrame | None,
        quarantine_frames: list[pl.DataFrame],
        raw_row_count: int,
        duplicate_row_count: int,
        rollover_adjusted_count: int,
        context: BatchIngestContext,
        outage_clustering_policy: OutageClusteringPolicy,
        now_utc: datetime,
    ) -> Result[PreVeeResult, DomainError]:
        silver_table = (
            silver_df.to_arrow().cast(SILVER_READINGS_SCHEMA)
            if silver_df is not None and not silver_df.is_empty()
            else empty_table(SILVER_READINGS_SCHEMA)
        )
        if quarantine_frames:
            q_combined = pl.concat(quarantine_frames, how="vertical").sort("row_index")
            quarantine_table = q_combined.to_arrow().cast(QUARANTINE_READINGS_SCHEMA)
        else:
            quarantine_table = empty_table(QUARANTINE_READINGS_SCHEMA)

        counts = BatchAccountingCounts(
            raw_row_count=raw_row_count,
            valid_row_count=silver_table.num_rows,
            quarantined_row_count=quarantine_table.num_rows,
            duplicate_row_count=duplicate_row_count,
        )
        if not counts.is_zero_loss_balanced:
            logger.error(
                "pre_vee_zero_loss_imbalance",
                batch_id=context.batch_id,
                raw_row_count=counts.raw_row_count,
                valid_row_count=counts.valid_row_count,
                quarantined_row_count=counts.quarantined_row_count,
                duplicate_row_count=counts.duplicate_row_count,
            )
            return Result.fail(
                InternalError(
                    code="ZERO_LOSS_RECONCILIATION_MISMATCH",
                    message=(
                        f"Batch '{context.batch_id}' failed Zero-Loss accounting: "
                        f"{counts.valid_row_count} + {counts.quarantined_row_count} + "
                        f"{counts.duplicate_row_count} != {counts.raw_row_count}."
                    ),
                    remediation_hint="Inspect Pre-VEE split logic; never commit an unbalanced batch.",
                )
            )

        outage_clusters = self._outage_clusterer.detect_clusters(
            silver_table,
            batch_id=context.batch_id,
            correlation_id=context.correlation_id,
            policy=outage_clustering_policy,
            now_utc=now_utc,
        )

        logger.info(
            "pre_vee_batch_evaluated",
            batch_id=context.batch_id,
            raw_row_count=counts.raw_row_count,
            valid_row_count=counts.valid_row_count,
            quarantined_row_count=counts.quarantined_row_count,
            duplicate_row_count=counts.duplicate_row_count,
            rollover_adjusted_count=rollover_adjusted_count,
            outage_clusters_count=len(outage_clusters),
        )
        return Result.ok(
            PreVeeResult(
                silver_table=silver_table,
                quarantine_table=quarantine_table,
                counts=counts,
                outage_clusters=outage_clusters,
                rollover_adjusted_count=rollover_adjusted_count,
            )
        )
