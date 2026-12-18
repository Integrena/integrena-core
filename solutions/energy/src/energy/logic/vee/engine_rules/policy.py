"""Immutable Pre-VEE policies, accounting counts, and feeder outage cluster DTOs."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import StrEnum

import pyarrow as pa

from energy.entities.models import MeterEventSeverity


class DstAmbiguousPolicy(StrEnum):
    """Policy governing naive local timestamps during 25-hour DST Fall-Back repeated hours."""

    MONOTONIC_FOLD = "MONOTONIC_FOLD"
    QUARANTINE_MISSING_OFFSET = "QUARANTINE_MISSING_OFFSET"


@dataclass(frozen=True)
class VeePolicy:
    """Configurable Pre-VEE plausibility, DST, unit, and rollover rules."""

    max_interval_value: Decimal = Decimal("100000.000000")
    median_spike_multiplier: Decimal | None = Decimal("50.0")
    min_median_for_spike_check: Decimal = Decimal("0.100000")
    dst_ambiguous_policy: DstAmbiguousPolicy = DstAmbiguousPolicy.MONOTONIC_FOLD
    require_known_meter_asset: bool = True
    enable_rollover_adjustment: bool = True
    enable_unit_normalization: bool = True


@dataclass(frozen=True)
class OutageClusteringPolicy:
    """Policy governing burst-safe spatial feeder outage clustering."""

    zero_voltage_threshold: float = 10.0
    feeder_cluster_threshold_meters: int = 5
    time_window_minutes: int = 15
    freshness_window_minutes: int = 0
    power_fail_status_mask: int = 0x08


@dataclass(frozen=True)
class FeederOutageCluster:
    """Spatial outage cluster emitted when meters report 0V or power-fail status words."""

    cluster_id: str
    batch_id: str
    feeder_id: str
    transformer_id: str | None
    severity: MeterEventSeverity
    outage_meter_count: int
    affected_meter_serials: tuple[str, ...]
    outage_start_utc: datetime
    correlation_id: str | None = None


@dataclass(frozen=True)
class BatchAccountingCounts:
    """Zero-Loss Reconciliation counts: raw == valid + quarantined + duplicate."""

    raw_row_count: int
    valid_row_count: int
    quarantined_row_count: int
    duplicate_row_count: int

    @property
    def is_zero_loss_balanced(self) -> bool:
        return (
            self.raw_row_count >= 0
            and self.valid_row_count >= 0
            and self.quarantined_row_count >= 0
            and self.duplicate_row_count >= 0
            and self.raw_row_count
            == (self.valid_row_count + self.quarantined_row_count + self.duplicate_row_count)
        )


@dataclass(frozen=True)
class PreVeeResult:
    """Immutable output of PolarsPreVeeEngine for a Bronze AMI batch."""

    silver_table: pa.Table
    quarantine_table: pa.Table
    counts: BatchAccountingCounts
    outage_clusters: tuple[FeederOutageCluster, ...]
    rollover_adjusted_count: int
