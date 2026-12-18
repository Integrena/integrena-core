"""Pure AMI batching & ingest context DTOs (generic object storage lives in platform/storage)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol, TypeVar

from energy.entities.models import (
    HesVendor,
    ProfileType,
)

T_contra = TypeVar("T_contra", contravariant=True)


class BatchFlusherPort(Protocol[T_contra]):
    """Outbound port invoked whenever a MicroBatchCoalescer flushes a sealed micro-batch."""

    async def flush_batch(
        self,
        *,
        stream_name: str,
        batch_id: str,
        records: Sequence[T_contra],
    ) -> None: ...


@dataclass(frozen=True)
class CoalescerMetrics:
    """Point-in-time snapshot of an in-memory MicroBatchCoalescer."""

    stream_name: str
    buffered_count: int
    batch_size_threshold: int
    window_duration_seconds: float
    total_flushes: int
    total_records_flushed: int


@dataclass(frozen=True)
class BatchIngestContext:
    """Envelope metadata carried alongside raw streams for vendor parsers and Silver sinks."""

    batch_id: str
    hes_vendor: HesVendor | str
    hes_endpoint_key: str
    source_filename: str
    default_meter_serial: str | None = None
    default_profile_type: ProfileType = ProfileType.INTERVAL_LOAD
    correlation_id: str | None = None
    default_iana_timezone: str = "UTC"
    partition_date_utc: datetime | None = None
    original_batch_id: str | None = None


@dataclass(frozen=True)
class SilverCommitReceipt:
    """Immutable receipt returned by Iceberg, ClickHouse, Parquet, or Composite Silver sinks."""

    batch_id: str
    sink_name: str
    committed_rows: int
    snapshot_ref: str
    silver_uri: str | None = None
