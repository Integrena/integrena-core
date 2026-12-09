"""Bounded, Parquet-bomb-safe SilverReadingsQueryPort adapter backed by ObjectStoragePort."""

from __future__ import annotations

import asyncio
import io
from datetime import UTC

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import structlog

from ami import (
    ObjectStoragePort,
    QuarantineQueryFilter,
    SilverQueryFilter,
    SilverQueryPage,
    SilverReadingsQueryPort,
)
from ami.schemas.arrow_schemas import (
    QUARANTINE_READINGS_SCHEMA,
    SILVER_READINGS_SCHEMA,
    empty_table,
)
from canonical import DomainError, Result

logger = structlog.get_logger(__name__)

MAX_UNCOMPRESSED_PARQUET_BYTES = 256 * 1024 * 1024  # 256 MiB Parquet-bomb ceiling
MAX_RAW_SNIPPET_BYTES = 64 * 1024


class _ParquetBombError(Exception):
    """Raised when an analytical Parquet artifact exceeds configured safety ceilings."""


def _read_parquet_table_bounded(
    parquet_bytes: bytes,
    *,
    max_uncompressed_bytes: int = MAX_UNCOMPRESSED_PARQUET_BYTES,
) -> pa.Table:
    pf = pq.ParquetFile(io.BytesIO(parquet_bytes))
    metadata = pf.metadata
    if metadata is not None:
        total_uncompressed = sum(
            metadata.row_group(rg_idx).total_byte_size for rg_idx in range(metadata.num_row_groups)
        )
        if total_uncompressed > max_uncompressed_bytes:
            raise _ParquetBombError(
                f"Parquet uncompressed size ({total_uncompressed} bytes) exceeds limit "
                f"({max_uncompressed_bytes} bytes)."
            )
    table = pf.read()
    if int(table.nbytes) > max_uncompressed_bytes:
        raise _ParquetBombError(
            f"Parquet materialized size ({table.nbytes} bytes) exceeds limit "
            f"({max_uncompressed_bytes} bytes)."
        )
    return table


def _filter_silver_table(table: pa.Table, query_filter: SilverQueryFilter) -> pa.Table:
    if table.num_rows == 0:
        return table
    filtered = table
    if query_filter.meter_serial and "meter_serial" in filtered.column_names:
        target = pa.scalar(query_filter.meter_serial.strip(), type=pa.string())
        filtered = filtered.filter(pc.equal(filtered["meter_serial"], target))
    if filtered.num_rows == 0:
        return filtered
    if query_filter.obis_code and "obis_code" in filtered.column_names:
        target = pa.scalar(query_filter.obis_code.strip(), type=pa.string())
        filtered = filtered.filter(pc.equal(filtered["obis_code"], target))
    if filtered.num_rows == 0:
        return filtered
    if query_filter.source_batch_id and "source_batch_id" in filtered.column_names:
        target = pa.scalar(query_filter.source_batch_id.strip(), type=pa.string())
        filtered = filtered.filter(pc.equal(filtered["source_batch_id"], target))
    if filtered.num_rows == 0:
        return filtered
    if query_filter.measured_from_utc is not None and "measured_at_utc" in filtered.column_names:
        from_ts = pa.scalar(
            query_filter.measured_from_utc.astimezone(UTC),
            type=filtered.schema.field("measured_at_utc").type,
        )
        filtered = filtered.filter(pc.greater_equal(filtered["measured_at_utc"], from_ts))
    if filtered.num_rows == 0:
        return filtered
    if query_filter.measured_to_utc is not None and "measured_at_utc" in filtered.column_names:
        to_ts = pa.scalar(
            query_filter.measured_to_utc.astimezone(UTC),
            type=filtered.schema.field("measured_at_utc").type,
        )
        filtered = filtered.filter(pc.less_equal(filtered["measured_at_utc"], to_ts))
    return filtered


def _filter_quarantine_table(table: pa.Table, query_filter: QuarantineQueryFilter) -> pa.Table:
    if table.num_rows == 0:
        return table
    filtered = table
    if query_filter.batch_id and "batch_id" in filtered.column_names:
        target = pa.scalar(query_filter.batch_id.strip(), type=pa.string())
        filtered = filtered.filter(pc.equal(filtered["batch_id"], target))
    if filtered.num_rows == 0:
        return filtered
    if query_filter.meter_serial and "meter_serial" in filtered.column_names:
        target = pa.scalar(query_filter.meter_serial.strip(), type=pa.string())
        filtered = filtered.filter(pc.equal(filtered["meter_serial"], target))
    if filtered.num_rows == 0:
        return filtered
    if query_filter.reason_code and "reason_code" in filtered.column_names:
        target = pa.scalar(query_filter.reason_code.strip().upper(), type=pa.string())
        filtered = filtered.filter(pc.equal(filtered["reason_code"], target))
    return filtered


def _slice_table(table: pa.Table, *, offset: int, limit: int) -> pa.Table:
    safe_offset = max(0, offset)
    safe_limit = max(1, min(limit, 1000))
    if safe_offset >= table.num_rows:
        return empty_table(table.schema)
    return table.slice(safe_offset, safe_limit)


class ParquetSilverQueryAdapter(SilverReadingsQueryPort):
    """Read-only Silver & Quarantine Parquet query adapter backed by ObjectStoragePort."""

    def __init__(
        self,
        *,
        object_storage: ObjectStoragePort,
        max_uncompressed_bytes: int = MAX_UNCOMPRESSED_PARQUET_BYTES,
    ) -> None:
        self._storage = object_storage
        self._max_uncompressed_bytes = max_uncompressed_bytes

    async def query_silver_page(
        self,
        parquet_uris: tuple[str, ...],
        query_filter: SilverQueryFilter,
    ) -> Result[SilverQueryPage, DomainError]:
        if not parquet_uris:
            return Result.ok(
                SilverQueryPage(table=empty_table(SILVER_READINGS_SCHEMA), total_count=0)
            )
        tables: list[pa.Table] = []
        for uri in parquet_uris:
            blob_res = await self._storage.get_bytes(uri)
            if blob_res.is_err:
                err = blob_res.unwrap_err()
                if err.code in ("OBJECT_NOT_FOUND", "NOT_FOUND"):
                    continue
                return Result.fail(err)
            try:
                raw_table = await asyncio.to_thread(
                    _read_parquet_table_bounded,
                    blob_res.unwrap(),
                    max_uncompressed_bytes=self._max_uncompressed_bytes,
                )
                filtered = await asyncio.to_thread(_filter_silver_table, raw_table, query_filter)
            except _ParquetBombError as exc:
                logger.exception("silver_parquet_bomb_detected", uri=uri)
                return Result.fail(
                    DomainError(
                        code="PARQUET_BOMB_DETECTED",
                        message=str(exc),
                        remediation_hint="Inspect Silver Parquet artifact size.",
                        retryable=False,
                    )
                )
            except (pa.ArrowException, OSError, ValueError) as exc:
                logger.exception("silver_parquet_read_failed", uri=uri)
                return Result.fail(
                    DomainError(
                        code="SILVER_READ_ERROR",
                        message=f"Failed to read Silver Parquet '{uri}': {exc}",
                        remediation_hint="Verify silver_uri points to a valid Silver Parquet file.",
                        retryable=False,
                    )
                )
            if filtered.num_rows > 0:
                tables.append(filtered)

        if not tables:
            return Result.ok(
                SilverQueryPage(table=empty_table(SILVER_READINGS_SCHEMA), total_count=0)
            )
        combined = (
            pa.concat_tables(tables, promote_options="default") if len(tables) > 1 else tables[0]
        )
        total_count = int(combined.num_rows)
        sliced = _slice_table(combined, offset=query_filter.offset, limit=query_filter.limit)
        return Result.ok(SilverQueryPage(table=sliced, total_count=total_count))

    async def query_silver(
        self,
        parquet_uris: tuple[str, ...],
        query_filter: SilverQueryFilter,
    ) -> Result[pa.Table, DomainError]:
        page_res = await self.query_silver_page(parquet_uris, query_filter)
        if page_res.is_err:
            return Result.fail(page_res.unwrap_err())
        return Result.ok(page_res.unwrap().table)

    async def query_quarantine(
        self,
        parquet_uris: tuple[str, ...],
        query_filter: QuarantineQueryFilter,
    ) -> Result[pa.Table, DomainError]:
        if not parquet_uris:
            return Result.ok(empty_table(QUARANTINE_READINGS_SCHEMA))
        tables: list[pa.Table] = []
        for uri in parquet_uris:
            blob_res = await self._storage.get_bytes(uri)
            if blob_res.is_err:
                err = blob_res.unwrap_err()
                if err.code in ("OBJECT_NOT_FOUND", "NOT_FOUND"):
                    continue
                return Result.fail(err)
            try:
                raw_table = await asyncio.to_thread(
                    _read_parquet_table_bounded,
                    blob_res.unwrap(),
                    max_uncompressed_bytes=self._max_uncompressed_bytes,
                )
                filtered = await asyncio.to_thread(
                    _filter_quarantine_table, raw_table, query_filter
                )
            except _ParquetBombError as exc:
                logger.exception("quarantine_parquet_bomb_detected", uri=uri)
                return Result.fail(
                    DomainError(
                        code="PARQUET_BOMB_DETECTED",
                        message=str(exc),
                        remediation_hint="Inspect Quarantine Parquet artifact size.",
                        retryable=False,
                    )
                )
            except (pa.ArrowException, OSError, ValueError) as exc:
                logger.exception("quarantine_parquet_read_failed", uri=uri)
                return Result.fail(
                    DomainError(
                        code="QUARANTINE_READ_ERROR",
                        message=f"Failed to read Quarantine Parquet '{uri}': {exc}",
                        remediation_hint="Verify quarantine_uri points to a valid Quarantine Parquet file.",
                        retryable=False,
                    )
                )
            if filtered.num_rows > 0:
                tables.append(filtered)

        if not tables:
            return Result.ok(empty_table(QUARANTINE_READINGS_SCHEMA))
        combined = (
            pa.concat_tables(tables, promote_options="default") if len(tables) > 1 else tables[0]
        )
        return Result.ok(
            _slice_table(combined, offset=query_filter.offset, limit=query_filter.limit)
        )

    async def fetch_raw_bronze_snippet(
        self,
        *,
        bronze_uri: str,
        raw_byte_offset: int,
        raw_byte_length: int,
    ) -> Result[str, DomainError]:
        bounded_length = max(1, min(raw_byte_length, MAX_RAW_SNIPPET_BYTES))
        bytes_res = await self._storage.get_byte_range(
            bronze_uri,
            offset=max(0, raw_byte_offset),
            length=bounded_length,
        )
        if bytes_res.is_err:
            return Result.fail(bytes_res.unwrap_err())
        return Result.ok(bytes_res.unwrap().decode("utf-8", errors="replace"))
