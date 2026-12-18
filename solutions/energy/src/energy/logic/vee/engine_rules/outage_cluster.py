"""Burst-safe spatial feeder outage clustering with adjacent-window straggler suppression."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import polars as pl
import pyarrow as pa

from energy.entities.models import (
    EnergyIdPrefix,
    MeterEventSeverity,
    QualityFlag,
)
from energy.logic.vee.engine_rules.policy import (
    FeederOutageCluster,
    OutageClusteringPolicy,
)
from seedwork import generate_id

_DEFAULT_FEEDER = "FDR-UNASSIGNED"


class FeederOutageClusterer:
    """Groups 0V and power-fail AMI readings into Feeder or Single-Meter outage clusters.

    - Collapses ``>= feeder_cluster_threshold_meters`` simultaneous outages on the same feeder within a
      time bucket into a single ``MeterEventSeverity.FEEDER`` incident.
    - Suppresses adjacent-bucket (``+/- 1`` window) ``SINGLE_METER`` straggler alerts for meters
      already covered by a ``FEEDER`` outage cluster.
    - Preserves each meter's own ``transformer_id`` on ``SINGLE_METER`` clusters, and emits
      ``transformer_id`` on a ``FEEDER`` cluster only when all affected meters share one unique
      transformer (otherwise ``None``).
    """

    def __init__(self, policy: OutageClusteringPolicy | None = None) -> None:
        self._policy = policy or OutageClusteringPolicy()

    def detect_clusters(
        self,
        silver_table: pa.Table,
        *,
        batch_id: str,
        correlation_id: str | None = None,
        policy: OutageClusteringPolicy | None = None,
        now_utc: datetime | None = None,
    ) -> tuple[FeederOutageCluster, ...]:
        """Run vectorized Polars outage detection and spatial feeder-level clustering."""
        if now_utc is not None and (now_utc.tzinfo is None or now_utc.utcoffset() is None):
            raise ValueError("now_utc must be timezone-aware UTC")

        if silver_table.num_rows == 0:
            return ()

        effective_policy = policy or self._policy
        df_obj = pl.from_arrow(silver_table)
        if not isinstance(df_obj, pl.DataFrame) or df_obj.is_empty():
            return ()

        power_fail_mask = effective_policy.power_fail_status_mask
        outage_df = df_obj.filter(
            (
                pl.col("voltage_v").is_not_null()
                & (pl.col("voltage_v") <= effective_policy.zero_voltage_threshold)
            )
            | (pl.col("quality_flag") == QualityFlag.POWER_FAIL_PARTIAL.value)
            | ((pl.col("status_word") & power_fail_mask) != 0)
        )
        if outage_df.is_empty():
            return ()

        if effective_policy.freshness_window_minutes > 0:
            effective_now = (now_utc or datetime.now(UTC)).astimezone(UTC)
            cutoff = effective_now - timedelta(minutes=effective_policy.freshness_window_minutes)
            outage_df = outage_df.filter(pl.col("measured_at_utc") >= cutoff)
            if outage_df.is_empty():
                return ()

        window_minutes = max(1, effective_policy.time_window_minutes)
        window_delta = timedelta(minutes=window_minutes)
        bucketed = outage_df.with_columns(
            pl.col("feeder_id").fill_null(_DEFAULT_FEEDER).alias("_feeder"),
            pl.col("measured_at_utc").dt.truncate(f"{window_minutes}m").alias("_bucket"),
        )

        per_meter = (
            bucketed.group_by(["_feeder", "_bucket", "meter_serial"])
            .agg(
                pl.col("measured_at_utc").min().alias("_earliest_utc"),
                pl.col("transformer_id").drop_nulls().first().alias("_transformer_id"),
            )
            .sort(["_feeder", "_bucket", "meter_serial"])
        )

        grouped = (
            per_meter.group_by(["_feeder", "_bucket"])
            .agg(
                pl.col("meter_serial").alias("_meters"),
                pl.col("_earliest_utc").min().alias("_cluster_start"),
                pl.col("_earliest_utc").alias("_meter_starts"),
                pl.col("_transformer_id").alias("_meter_transformers"),
                pl.col("_transformer_id").drop_nulls().unique().alias("_unique_transformers"),
            )
            .sort(["_feeder", "_bucket"])
        )

        feeder_clusters: list[FeederOutageCluster] = []
        # Track (feeder_id, meter_serial, bucket) covered by feeder-level outage clusters
        feeder_covered: dict[tuple[str, str], list[datetime]] = {}
        pending_singles: list[tuple[str, datetime, str | None, str, datetime]] = []

        for row in grouped.iter_rows(named=True):
            feeder_id = str(row["_feeder"])
            bucket_dt: datetime = row["_bucket"]
            unique_tx: list[str] = [str(t) for t in row["_unique_transformers"]]
            feeder_transformer_id = unique_tx[0] if len(unique_tx) == 1 else None
            meters_raw: list[str] = [str(m) for m in row["_meters"]]
            meter_starts_raw: list[datetime] = list(row["_meter_starts"])
            meter_transformers_raw: list[str | None] = [
                None if t is None else str(t) for t in row["_meter_transformers"]
            ]
            cluster_start: datetime = row["_cluster_start"]

            if len(meters_raw) >= effective_policy.feeder_cluster_threshold_meters:
                feeder_clusters.append(
                    FeederOutageCluster(
                        cluster_id=generate_id(EnergyIdPrefix.METER_EVENT),
                        batch_id=batch_id,
                        feeder_id=feeder_id,
                        transformer_id=feeder_transformer_id,
                        severity=MeterEventSeverity.FEEDER,
                        outage_meter_count=len(meters_raw),
                        affected_meter_serials=tuple(meters_raw),
                        outage_start_utc=cluster_start,
                        correlation_id=correlation_id,
                    )
                )
                for m_serial in meters_raw:
                    feeder_covered.setdefault((feeder_id, m_serial), []).append(bucket_dt)
            else:
                for m_serial, m_start, m_tx in zip(
                    meters_raw, meter_starts_raw, meter_transformers_raw, strict=True
                ):
                    pending_singles.append((feeder_id, bucket_dt, m_tx, m_serial, m_start))

        # Suppress single-meter stragglers within +/- 1 window of a FEEDER cluster,
        # and deduplicate contiguous single-meter buckets keyed by (feeder_id, meter_serial).
        single_clusters: list[FeederOutageCluster] = []
        last_single_bucket: dict[tuple[str, str], datetime] = {}

        for feeder_id, bucket_dt, meter_transformer_id, m_serial, m_start in pending_singles:
            covered_buckets = feeder_covered.get((feeder_id, m_serial), ())
            if any(abs(bucket_dt - cb) <= window_delta for cb in covered_buckets):
                continue
            dedup_key = (feeder_id, m_serial)
            prev_bucket = last_single_bucket.get(dedup_key)
            if (
                prev_bucket is not None
                and timedelta(0) <= (bucket_dt - prev_bucket) <= window_delta
            ):
                last_single_bucket[dedup_key] = bucket_dt
                continue
            last_single_bucket[dedup_key] = bucket_dt
            single_clusters.append(
                FeederOutageCluster(
                    cluster_id=generate_id(EnergyIdPrefix.METER_EVENT),
                    batch_id=batch_id,
                    feeder_id=feeder_id,
                    transformer_id=meter_transformer_id,
                    severity=MeterEventSeverity.SINGLE_METER,
                    outage_meter_count=1,
                    affected_meter_serials=(m_serial,),
                    outage_start_utc=m_start,
                    correlation_id=correlation_id,
                )
            )

        return tuple(feeder_clusters + single_clusters)
