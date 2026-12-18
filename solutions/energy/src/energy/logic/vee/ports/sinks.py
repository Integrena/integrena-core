"""Hexagonal swappable Silver sink, async query, asset snapshot, and ArrowStream transport ports."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

import pyarrow as pa

from energy.logic.vee.ports.storage import (
    BatchIngestContext,
    SilverCommitReceipt,
)
from seedwork import DomainError, Result


@dataclass(frozen=True)
class SilverQueryFilter:
    """Bounded read-only query predicate for Silver meter readings."""

    meter_serial: str | None = None
    obis_code: str | None = None
    source_batch_id: str | None = None
    measured_from_utc: datetime | None = None
    measured_to_utc: datetime | None = None
    limit: int = 1000
    offset: int = 0


@dataclass(frozen=True)
class SilverQueryPage:
    """Paginated Silver query result preserving true pre-slice total matching row count."""

    table: pa.Table
    total_count: int


@dataclass(frozen=True)
class QuarantineQueryFilter:
    """Bounded read-only query predicate for quarantined AMI rows."""

    batch_id: str | None = None
    meter_serial: str | None = None
    reason_code: str | None = None
    limit: int = 1000
    offset: int = 0


class ArrowStreamTransportPort(Protocol):
    """Protocol for streaming raw Arrow IPC Stream buffers into an analytical OLAP store."""

    async def insert_arrow_stream(
        self,
        table: str,
        arrow_ipc_bytes: bytes,
        *,
        dedup_token: str | None = None,
    ) -> Result[None, DomainError]: ...


class MeterAssetSnapshotPort(Protocol):
    """Provides a compact SCD Type-2 MeterAsset PyArrow table for vectorized Pre-VEE joins."""

    async def load_assets_table(
        self,
        meter_serials: frozenset[str] | None = None,
    ) -> Result[pa.Table, DomainError]: ...


class QuarantineSinkPort(Protocol):
    """Narrow outbound port for writing quarantined AMI rows without concrete sink coupling."""

    async def write_quarantine(
        self,
        table: pa.Table,
        context: BatchIngestContext,
    ) -> Result[str | None, DomainError]: ...


class SilverReadingsSinkPort(Protocol):
    """Swappable Silver dataset sink (Parquet, Apache Iceberg REST, ClickHouse, or Composite)."""

    @property
    def sink_name(self) -> str: ...

    async def write_silver(
        self,
        table: pa.Table,
        context: BatchIngestContext,
    ) -> Result[SilverCommitReceipt, DomainError]: ...

    async def write_quarantine(
        self,
        table: pa.Table,
        context: BatchIngestContext,
    ) -> Result[str | None, DomainError]: ...


class SilverReadingsQueryPort(Protocol):
    """Async read-only analytical query port over Silver & Quarantine Parquet datasets."""

    async def query_silver(
        self,
        parquet_uris: tuple[str, ...],
        query_filter: SilverQueryFilter,
    ) -> Result[pa.Table, DomainError]: ...

    async def query_silver_page(
        self,
        parquet_uris: tuple[str, ...],
        query_filter: SilverQueryFilter,
    ) -> Result[SilverQueryPage, DomainError]: ...

    async def query_quarantine(
        self,
        parquet_uris: tuple[str, ...],
        query_filter: QuarantineQueryFilter,
    ) -> Result[pa.Table, DomainError]: ...

    async def fetch_raw_bronze_snippet(
        self,
        *,
        bronze_uri: str,
        raw_byte_offset: int,
        raw_byte_length: int,
    ) -> Result[str, DomainError]: ...
