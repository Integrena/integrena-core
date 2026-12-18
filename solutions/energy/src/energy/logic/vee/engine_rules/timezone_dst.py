"""IANA timezone & DST (23h Spring-Forward / 25h Fall-Back) scalar and Polars vectorized resolvers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import polars as pl

from energy.entities.models import QuarantineReasonCode
from energy.logic.vee.engine_rules.policy import DstAmbiguousPolicy
from seedwork import DomainError, Result, ValidationError

_EXPLICIT_OFFSET_REGEX = r"(?:[Zz]|[+-]\d{2}:?\d{2})$"


@dataclass(frozen=True, slots=True)
class ResolvedTimestamp:
    """Normalized UTC instant paired with local ISO wall-clock and DST transition metadata."""

    utc: datetime
    local_iso: str
    is_dst_transition: bool
    was_ambiguous_resolved: bool


def _is_ambiguous_local_wall_clock(local_dt: datetime, tz: ZoneInfo) -> bool:
    naive = local_dt.replace(tzinfo=None)
    return (
        naive.replace(tzinfo=tz, fold=0).utcoffset() != naive.replace(tzinfo=tz, fold=1).utcoffset()
    )


def _crosses_dst_offset(utc_dt: datetime, tz: ZoneInfo, interval_minutes: int = 60) -> bool:
    prior = (utc_dt - timedelta(minutes=max(1, interval_minutes))).astimezone(tz).utcoffset()
    curr = utc_dt.astimezone(tz).utcoffset()
    return prior != curr


def resolve_timestamp(
    raw_ts: str | None,
    *,
    iana_timezone: str,
    ambiguous_policy: DstAmbiguousPolicy = DstAmbiguousPolicy.MONOTONIC_FOLD,
    ambiguous_seen_counts: dict[tuple[str, str, str], int] | None = None,
    series_key: tuple[str, str] = ("", ""),
) -> Result[ResolvedTimestamp, DomainError]:
    """Parse one ISO-8601 vendor timestamp into UTC with exact DST 23h/25h disambiguation.

    - Explicit-offset timestamps preserve their exact UTC instant and tag
      ``is_dst_transition=True`` + ``was_ambiguous_resolved=True`` when resolving a Fall-Back hour.
    - Naive local timestamps in a 23h Spring-Forward gap fail with ``INVALID_TIMESTAMP``.
    - Naive local timestamps in a 25h Fall-Back hour either resolve monotonically
      (1st -> fold=0, 2nd -> fold=1, 3rd+ -> ``AMBIGUOUS_DST_MISSING_OFFSET``) or quarantine.
    """
    if raw_ts is None or not raw_ts.strip():
        return Result.fail(
            ValidationError(
                code=QuarantineReasonCode.INVALID_TIMESTAMP.value,
                message="Missing reading timestamp.",
                remediation_hint=QuarantineReasonCode.INVALID_TIMESTAMP.remediation_hint,
            )
        )

    try:
        tz = ZoneInfo(iana_timezone)
    except ZoneInfoNotFoundError:
        return Result.fail(
            ValidationError(
                code=QuarantineReasonCode.INVALID_TIMESTAMP.value,
                message=f"Unknown IANA timezone '{iana_timezone}'.",
                remediation_hint=QuarantineReasonCode.INVALID_TIMESTAMP.remediation_hint,
            )
        )

    cleaned = raw_ts.strip()
    normalized_iso = f"{cleaned[:-1]}+00:00" if cleaned.endswith(("Z", "z")) else cleaned
    try:
        parsed = datetime.fromisoformat(normalized_iso)
    except ValueError:
        return Result.fail(
            ValidationError(
                code=QuarantineReasonCode.INVALID_TIMESTAMP.value,
                message=f"Unparseable ISO-8601 timestamp '{raw_ts}'.",
                remediation_hint=QuarantineReasonCode.INVALID_TIMESTAMP.remediation_hint,
            )
        )

    if parsed.tzinfo is not None and parsed.utcoffset() is not None:
        utc_dt = parsed.astimezone(UTC)
        local_dt = utc_dt.astimezone(tz)
        ambiguous_resolved = _is_ambiguous_local_wall_clock(local_dt, tz)
        is_dst = ambiguous_resolved or _crosses_dst_offset(utc_dt, tz)
        return Result.ok(
            ResolvedTimestamp(
                utc=utc_dt,
                local_iso=local_dt.isoformat(),
                is_dst_transition=is_dst,
                was_ambiguous_resolved=ambiguous_resolved,
            )
        )

    dt_fold0 = parsed.replace(tzinfo=tz, fold=0)
    dt_fold1 = parsed.replace(tzinfo=tz, fold=1)

    roundtrip_local = dt_fold0.astimezone(UTC).astimezone(tz).replace(tzinfo=None)
    if roundtrip_local != parsed:
        return Result.fail(
            ValidationError(
                code=QuarantineReasonCode.INVALID_TIMESTAMP.value,
                message=(
                    f"Timestamp '{raw_ts}' falls inside non-existent DST Spring-Forward gap "
                    f"for timezone '{iana_timezone}'."
                ),
                remediation_hint=QuarantineReasonCode.INVALID_TIMESTAMP.remediation_hint,
            )
        )

    is_ambiguous_fallback = dt_fold0.utcoffset() != dt_fold1.utcoffset()
    if is_ambiguous_fallback:
        if ambiguous_policy is DstAmbiguousPolicy.QUARANTINE_MISSING_OFFSET:
            return Result.fail(
                ValidationError(
                    code=QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.value,
                    message=(
                        f"Ambiguous DST Fall-Back timestamp '{raw_ts}' in '{iana_timezone}' "
                        "lacks explicit UTC offset."
                    ),
                    remediation_hint=QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.remediation_hint,
                )
            )
        tracker = ambiguous_seen_counts if ambiguous_seen_counts is not None else {}
        key = (series_key[0], series_key[1], parsed.isoformat())
        seen_count = tracker.get(key, 0)
        if seen_count >= 2:
            return Result.fail(
                ValidationError(
                    code=QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.value,
                    message=(
                        f"More than two naive occurrences of ambiguous Fall-Back timestamp "
                        f"'{raw_ts}' in '{iana_timezone}'."
                    ),
                    remediation_hint=QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.remediation_hint,
                )
            )
        tracker[key] = seen_count + 1
        chosen = dt_fold0 if seen_count == 0 else dt_fold1
        utc_dt = chosen.astimezone(UTC)
        return Result.ok(
            ResolvedTimestamp(
                utc=utc_dt,
                local_iso=chosen.isoformat(),
                is_dst_transition=True,
                was_ambiguous_resolved=True,
            )
        )

    utc_dt = dt_fold0.astimezone(UTC)
    return Result.ok(
        ResolvedTimestamp(
            utc=utc_dt,
            local_iso=dt_fold0.isoformat(),
            is_dst_transition=_crosses_dst_offset(utc_dt, tz),
            was_ambiguous_resolved=False,
        )
    )


def resolve_timestamps_polars(
    df: pl.DataFrame,
    *,
    ts_col: str,
    tz_col: str,
    out_prefix: str,
    ambiguous_policy: DstAmbiguousPolicy,
    fold_group_cols: tuple[str, ...],
) -> pl.DataFrame:
    """Vectorized Polars IANA -> UTC timestamp resolution partitioned by distinct timezone.

    Adds columns:
    - ``{out_prefix}_utc`` (Datetime('us', 'UTC'), nullable on error)
    - ``{out_prefix}_local_iso`` (String, nullable on error)
    - ``{out_prefix}_is_dst`` (Boolean)
    - ``{out_prefix}_ambig_resolved`` (Boolean)
    - ``{out_prefix}_err_code`` (String, nullable)
    - ``{out_prefix}_err_detail`` (String, nullable)
    """
    if df.is_empty():
        return df.with_columns(
            pl.lit(None, dtype=pl.Datetime("us", "UTC")).alias(f"{out_prefix}_utc"),
            pl.lit(None, dtype=pl.String).alias(f"{out_prefix}_local_iso"),
            pl.lit(False, dtype=pl.Boolean).alias(f"{out_prefix}_is_dst"),
            pl.lit(False, dtype=pl.Boolean).alias(f"{out_prefix}_ambig_resolved"),
            pl.lit(None, dtype=pl.String).alias(f"{out_prefix}_err_code"),
            pl.lit(None, dtype=pl.String).alias(f"{out_prefix}_err_detail"),
        )

    work = df.with_columns(
        pl.col(ts_col).str.strip_chars().alias("_ts_clean"),
        pl.col(ts_col)
        .str.strip_chars()
        .str.contains(_EXPLICIT_OFFSET_REGEX)
        .fill_null(False)
        .alias("_has_off"),
    )

    distinct_tzs: list[str] = [
        str(v) for v in work.get_column(tz_col).fill_null("UTC").unique().to_list()
    ]

    partitions: list[pl.DataFrame] = []
    for tz_name in distinct_tzs:
        part = work.filter(pl.col(tz_col).fill_null("UTC") == tz_name)
        if part.is_empty():
            continue
        try:
            ZoneInfo(tz_name)
        except ZoneInfoNotFoundError:
            partitions.append(
                part.with_columns(
                    pl.lit(None, dtype=pl.Datetime("us", "UTC")).alias(f"{out_prefix}_utc"),
                    pl.lit(None, dtype=pl.String).alias(f"{out_prefix}_local_iso"),
                    pl.lit(False, dtype=pl.Boolean).alias(f"{out_prefix}_is_dst"),
                    pl.lit(False, dtype=pl.Boolean).alias(f"{out_prefix}_ambig_resolved"),
                    pl.lit(QuarantineReasonCode.INVALID_TIMESTAMP.value).alias(
                        f"{out_prefix}_err_code"
                    ),
                    pl.lit(f"Unknown IANA timezone '{tz_name}'.").alias(f"{out_prefix}_err_detail"),
                )
            )
            continue

        partitions.append(
            _resolve_tz_partition(
                part,
                tz_name=tz_name,
                out_prefix=out_prefix,
                ambiguous_policy=ambiguous_policy,
                fold_group_cols=fold_group_cols,
            )
        )

    combined = pl.concat(partitions, how="vertical")
    return combined.drop(["_ts_clean", "_has_off"])


def _resolve_tz_partition(
    part: pl.DataFrame,
    *,
    tz_name: str,
    out_prefix: str,
    ambiguous_policy: DstAmbiguousPolicy,
    fold_group_cols: tuple[str, ...],
) -> pl.DataFrame:
    # 1. Explicit-offset path (mask BEFORE str.to_datetime so Polars never infers format from wrong branch)
    aware_utc = (
        pl.when(pl.col("_has_off"))
        .then(pl.col("_ts_clean"))
        .otherwise(None)
        .str.to_datetime(time_unit="us", time_zone="UTC", strict=False)
    )
    # 2. Naive local path
    naive_dt = (
        pl.when(~pl.col("_has_off"))
        .then(pl.col("_ts_clean"))
        .otherwise(None)
        .str.to_datetime(time_unit="us", strict=False)
    )

    staged = part.with_columns(
        aware_utc.alias("_aware_utc"),
        naive_dt.alias("_naive_dt"),
    ).with_columns(
        pl.col("_naive_dt")
        .dt.replace_time_zone(tz_name, ambiguous="earliest", non_existent="null")
        .dt.convert_time_zone("UTC")
        .alias("_naive_earliest_utc"),
        pl.col("_naive_dt")
        .dt.replace_time_zone(tz_name, ambiguous="latest", non_existent="null")
        .dt.convert_time_zone("UTC")
        .alias("_naive_latest_utc"),
    )

    # Fold rank strictly over (fold_group_cols..., parsed _naive_dt) so formatting differences match
    group_cols = [*list(fold_group_cols), "_naive_dt"]
    staged = staged.with_columns(
        (
            pl.col("_naive_earliest_utc").is_not_null()
            & pl.col("_naive_latest_utc").is_not_null()
            & (pl.col("_naive_earliest_utc") != pl.col("_naive_latest_utc"))
        ).alias("_naive_is_ambig"),
        (pl.col("_naive_dt").is_not_null() & pl.col("_naive_earliest_utc").is_null()).alias(
            "_naive_is_gap"
        ),
    ).with_columns(pl.int_range(pl.len()).over(group_cols).alias("_fold_rank"))

    if ambiguous_policy is DstAmbiguousPolicy.QUARANTINE_MISSING_OFFSET:
        naive_resolved_utc = (
            pl.when(pl.col("_naive_is_ambig")).then(None).otherwise(pl.col("_naive_earliest_utc"))
        )
        naive_ambig_err = pl.col("_naive_is_ambig")
        naive_ambig_resolved = pl.lit(False)
    else:
        naive_resolved_utc = (
            pl.when(pl.col("_naive_is_ambig") & (pl.col("_fold_rank") == 0))
            .then(pl.col("_naive_earliest_utc"))
            .when(pl.col("_naive_is_ambig") & (pl.col("_fold_rank") == 1))
            .then(pl.col("_naive_latest_utc"))
            .when(pl.col("_naive_is_ambig"))
            .then(None)
            .otherwise(pl.col("_naive_earliest_utc"))
        )
        naive_ambig_err = pl.col("_naive_is_ambig") & (pl.col("_fold_rank") >= 2)
        naive_ambig_resolved = pl.col("_naive_is_ambig") & (pl.col("_fold_rank") < 2)

    final_utc_expr = (
        pl.when(pl.col("_has_off")).then(pl.col("_aware_utc")).otherwise(naive_resolved_utc)
    )

    staged = staged.with_columns(
        final_utc_expr.alias("_final_utc"),
        naive_ambig_err.alias("_naive_ambig_err"),
        naive_ambig_resolved.alias("_naive_ambig_resolved"),
    )

    # Detect exact Fall-Back ambiguity on explicit-offset timestamps as well
    local_wall = pl.col("_final_utc").dt.convert_time_zone(tz_name)
    local_naive = local_wall.dt.replace_time_zone(None)
    aware_is_ambig = (
        pl.col("_has_off")
        & pl.col("_final_utc").is_not_null()
        & (
            local_naive.dt.replace_time_zone(tz_name, ambiguous="earliest", non_existent="null")
            != local_naive.dt.replace_time_zone(tz_name, ambiguous="latest", non_existent="null")
        )
    )
    crosses_offset = pl.col("_final_utc").is_not_null() & (
        (pl.col("_final_utc") - pl.duration(hours=1))
        .dt.convert_time_zone(tz_name)
        .dt.strftime("%z")
        != local_wall.dt.strftime("%z")
    )

    err_code_expr = (
        pl.when(pl.col("_ts_clean").is_null() | (pl.col("_ts_clean") == ""))
        .then(pl.lit(QuarantineReasonCode.INVALID_TIMESTAMP.value))
        .when(pl.col("_naive_is_gap"))
        .then(pl.lit(QuarantineReasonCode.INVALID_TIMESTAMP.value))
        .when(pl.col("_naive_ambig_err"))
        .then(pl.lit(QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.value))
        .when(pl.col("_final_utc").is_null())
        .then(pl.lit(QuarantineReasonCode.INVALID_TIMESTAMP.value))
        .otherwise(None)
    )
    err_detail_expr = (
        pl.when(pl.col("_ts_clean").is_null() | (pl.col("_ts_clean") == ""))
        .then(pl.lit("Missing reading timestamp."))
        .when(pl.col("_naive_is_gap"))
        .then(
            pl.lit(f"Timestamp falls inside non-existent DST Spring-Forward gap for '{tz_name}'.")
        )
        .when(pl.col("_naive_ambig_err"))
        .then(
            pl.lit(f"Ambiguous DST Fall-Back timestamp in '{tz_name}' missing explicit UTC offset.")
        )
        .when(pl.col("_final_utc").is_null())
        .then(pl.lit("Unparseable ISO-8601 timestamp."))
        .otherwise(None)
    )

    return staged.with_columns(
        pl.col("_final_utc").alias(f"{out_prefix}_utc"),
        pl.when(local_wall.dt.microsecond() != 0)
        .then(local_wall.dt.strftime("%Y-%m-%dT%H:%M:%S%.6f%:z"))
        .otherwise(local_wall.dt.strftime("%Y-%m-%dT%H:%M:%S%:z"))
        .alias(f"{out_prefix}_local_iso"),
        (pl.col("_naive_ambig_resolved") | aware_is_ambig | crosses_offset)
        .fill_null(False)
        .alias(f"{out_prefix}_is_dst"),
        (pl.col("_naive_ambig_resolved") | aware_is_ambig)
        .fill_null(False)
        .alias(f"{out_prefix}_ambig_resolved"),
        err_code_expr.alias(f"{out_prefix}_err_code"),
        err_detail_expr.alias(f"{out_prefix}_err_detail"),
    ).drop(
        [
            "_aware_utc",
            "_naive_dt",
            "_naive_earliest_utc",
            "_naive_latest_utc",
            "_naive_is_ambig",
            "_naive_is_gap",
            "_fold_rank",
            "_final_utc",
            "_naive_ambig_err",
            "_naive_ambig_resolved",
        ]
    )
