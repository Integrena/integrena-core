"""Immutable configuration and telemetry DTOs for the Outage Burst & Scale Benchmark."""

from __future__ import annotations

import math
from dataclasses import dataclass
from enum import StrEnum

from seedwork import JsonDict


class OutageBurstPreset(StrEnum):
    """Pre-defined scale and outage burst certification profiles."""

    CI_FAST = "ci"
    FULL_BURST = "full-burst"
    TEN_MILLION_SCALE = "10m-scale"


def _require_pos_int(name: str, value: int) -> None:
    if isinstance(value, bool) or value < 1:
        raise ValueError(f"{name} must be an int >= 1, got {value!r}")


def _require_non_neg_int(name: str, value: int) -> None:
    if isinstance(value, bool) or value < 0:
        raise ValueError(f"{name} must be an int >= 0, got {value!r}")


@dataclass(frozen=True)
class OutageBurstConfig:
    """Validated benchmark parameters for concurrent Outage Burst + AMI Backfill testing."""

    outage_event_count: int = 5_000
    outage_feeder_count: int = 50
    outage_batch_size: int = 500
    outage_poison_pill_count: int = 10
    outage_duplicate_count: int = 50
    ami_meter_count: int = 100
    ami_meters_per_batch: int = 2_000
    ami_intervals_per_meter: int = 96
    ami_corrupt_rows: int = 10
    ami_unknown_meter_rows: int = 10
    ami_negative_non_solar_rows: int = 5
    ami_chunk_size: int = 25_000
    outage_sla_p99_ms: float = 5_000.0
    max_peak_ram_mb: float = 2_048.0
    verify_crash_recovery: bool = True

    def __post_init__(self) -> None:
        _require_pos_int("outage_event_count", self.outage_event_count)
        _require_pos_int("outage_feeder_count", self.outage_feeder_count)
        _require_pos_int("outage_batch_size", self.outage_batch_size)
        _require_non_neg_int("outage_poison_pill_count", self.outage_poison_pill_count)
        _require_non_neg_int("outage_duplicate_count", self.outage_duplicate_count)
        _require_pos_int("ami_meter_count", self.ami_meter_count)
        _require_pos_int("ami_meters_per_batch", self.ami_meters_per_batch)
        _require_pos_int("ami_intervals_per_meter", self.ami_intervals_per_meter)
        _require_non_neg_int("ami_corrupt_rows", self.ami_corrupt_rows)
        _require_non_neg_int("ami_unknown_meter_rows", self.ami_unknown_meter_rows)
        _require_non_neg_int("ami_negative_non_solar_rows", self.ami_negative_non_solar_rows)
        _require_pos_int("ami_chunk_size", self.ami_chunk_size)
        if (
            isinstance(self.outage_sla_p99_ms, bool)
            or not math.isfinite(self.outage_sla_p99_ms)
            or self.outage_sla_p99_ms <= 0.0
        ):
            raise ValueError(
                f"outage_sla_p99_ms must be finite > 0, got {self.outage_sla_p99_ms!r}"
            )
        if (
            isinstance(self.max_peak_ram_mb, bool)
            or not math.isfinite(self.max_peak_ram_mb)
            or self.max_peak_ram_mb <= 0.0
        ):
            raise ValueError(f"max_peak_ram_mb must be finite > 0, got {self.max_peak_ram_mb!r}")

    @property
    def effective_duplicate_count(self) -> int:
        return min(self.outage_duplicate_count, self.outage_event_count)

    @classmethod
    def for_preset(cls, preset: OutageBurstPreset) -> OutageBurstConfig:
        if preset is OutageBurstPreset.CI_FAST:
            return cls()
        if preset is OutageBurstPreset.FULL_BURST:
            return cls(
                outage_event_count=500_000,
                outage_feeder_count=100,
                outage_batch_size=2_000,
                outage_poison_pill_count=100,
                outage_duplicate_count=2_500,
                ami_meter_count=5_000,
                ami_meters_per_batch=1_000,
                ami_intervals_per_meter=96,
                ami_corrupt_rows=100,
                ami_unknown_meter_rows=100,
                ami_negative_non_solar_rows=50,
                ami_chunk_size=50_000,
            )
        return cls(
            outage_event_count=500_000,
            outage_feeder_count=200,
            outage_batch_size=2_500,
            outage_poison_pill_count=250,
            outage_duplicate_count=5_000,
            ami_meter_count=25_000,
            ami_meters_per_batch=1_000,
            ami_intervals_per_meter=96,
            ami_corrupt_rows=100,
            ami_unknown_meter_rows=100,
            ami_negative_non_solar_rows=50,
            ami_chunk_size=50_000,
        )


@dataclass(frozen=True)
class OutageBurstReport:
    """Certified telemetry and SLA verification report for one Outage Burst benchmark run."""

    outage_events_published: int
    outage_unique_persisted: int
    outage_oms_delivered: int
    outage_poison_pills_dlq: int
    outage_elapsed_seconds: float
    outage_throughput_eps: float
    outage_e2e_latency_p50_ms: float
    outage_e2e_latency_p95_ms: float
    outage_e2e_latency_p99_ms: float
    outage_e2e_latency_max_ms: float
    outage_batch_proc_p99_ms: float
    ami_batches_processed: int
    ami_raw_rows: int
    ami_valid_rows: int
    ami_quarantined_rows: int
    ami_duplicate_rows: int
    ami_elapsed_seconds: float
    ami_throughput_rps: float
    ami_zero_loss_verified: bool
    crash_recovery_verified: bool
    peak_rss_mb: float
    peak_arrow_pool_mb: float
    sla_passed: bool
    failure_reasons: tuple[str, ...] = ()
    baseline_rss_mb: float = 0.0
    rss_growth_mb: float = 0.0
    arrow_pool_growth_mb: float = 0.0

    def to_json_dict(self) -> JsonDict:
        return {
            "outage_burst": {
                "events_published": self.outage_events_published,
                "unique_outages_persisted": self.outage_unique_persisted,
                "oms_outages_delivered": self.outage_oms_delivered,
                "poison_pills_dlq": self.outage_poison_pills_dlq,
                "elapsed_seconds": round(self.outage_elapsed_seconds, 4),
                "throughput_eps": round(self.outage_throughput_eps, 2),
                "e2e_latency_p50_ms": round(self.outage_e2e_latency_p50_ms, 3),
                "e2e_latency_p95_ms": round(self.outage_e2e_latency_p95_ms, 3),
                "e2e_latency_p99_ms": round(self.outage_e2e_latency_p99_ms, 3),
                "e2e_latency_max_ms": round(self.outage_e2e_latency_max_ms, 3),
                "batch_proc_p99_ms": round(self.outage_batch_proc_p99_ms, 3),
            },
            "ami_backfill": {
                "batches_processed": self.ami_batches_processed,
                "raw_rows": self.ami_raw_rows,
                "valid_rows": self.ami_valid_rows,
                "quarantined_rows": self.ami_quarantined_rows,
                "duplicate_rows": self.ami_duplicate_rows,
                "elapsed_seconds": round(self.ami_elapsed_seconds, 4),
                "throughput_rps": round(self.ami_throughput_rps, 2),
                "zero_loss_verified": self.ami_zero_loss_verified,
            },
            "resilience": {
                "crash_recovery_verified": self.crash_recovery_verified,
                "baseline_rss_mb": round(self.baseline_rss_mb, 3),
                "peak_rss_mb": round(self.peak_rss_mb, 3),
                "rss_growth_mb": round(self.rss_growth_mb, 3),
                "peak_arrow_pool_mb": round(self.peak_arrow_pool_mb, 3),
                "arrow_pool_growth_mb": round(self.arrow_pool_growth_mb, 3),
            },
            "sla_passed": self.sla_passed,
            "failure_reasons": list(self.failure_reasons),
        }
