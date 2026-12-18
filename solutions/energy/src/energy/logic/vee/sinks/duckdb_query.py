"""Async DuckDB read-only query adapter with Parquet predicate pushdown & compressed Bronze snippets."""

from __future__ import annotations

import asyncio
import contextlib
import io

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import structlog

from energy.logic.vee.ports.sinks import (
    QuarantineQueryFilter,
    SilverQueryFilter,
)
from energy.logic.vee.schemas.arrow_schemas import (
    MAX_UNCOMPRESSED_TABLE_BYTES,
    QUARANTINE_READINGS_SCHEMA,
    SILVER_READINGS_SCHEMA,
    empty_table,
)
from seedwork import (
    DomainError,
    NotFoundError,
    PayloadTooLargeError,
    Result,
    UpstreamFailureError,
    ValidationError,
)
from storage.codecs import StorageCodec
from storage.ports import (
    CompressionCodec,
    ObjectNotFoundError,
    ObjectStoragePort,
)

logger = structlog.get_logger(__name__)

MAX_QUERY_LIMIT = 10_000
MAX_BRONZE_SNIPPET_BYTES = 64 * 1024  # 64 KiB cap for safe UI/API raw snippet inspection
MAX_COMPRESSED_SNIPPET_SCAN_BYTES = 128 * 1024 * 1024  # 128 MiB cap when scanning .gz/.zst


def _combine_expressions(expressions: list[pc.Expression]) -> pc.Expression | None:
    if not expressions:
        return None
    combined = expressions[0]
    for expr in expressions[1:]:
        combined = combined & expr
    return combined


def _read_filtered_parquet(
    data: bytes,
    *,
    filter_expr: pc.Expression | None,
    max_uncompressed_bytes: int = MAX_UNCOMPRESSED_TABLE_BYTES,
) -> Result[pa.Table, DomainError]:
    """Read Parquet with PyArrow row-group predicate pushdown and decoded byte bomb guard."""
    if not data.startswith(b"PAR1"):
        return Result.fail(
            UpstreamFailureError(
                code="MALFORMED_PARQUET",
                message="Invalid Parquet payload: missing 'PAR1' magic header.",
                remediation_hint="Verify the Silver or Quarantine object is a valid Parquet file.",
            )
        )
    try:
        buf = io.BytesIO(data)
        pf = pq.ParquetFile(buf)
        meta = pf.metadata
        uncompressed_total = sum(
            int(meta.row_group(i).total_byte_size) for i in range(meta.num_row_groups)
        )
        if uncompressed_total > max_uncompressed_bytes:
            return Result.fail(
                PayloadTooLargeError(
                    code="PARQUET_BOMB_DETECTED",
                    message=(
                        f"Parquet uncompressed size ({uncompressed_total} bytes) exceeds "
                        f"safety ceiling ({max_uncompressed_bytes} bytes)."
                    ),
                    remediation_hint="Reject oversized or bomb Parquet payload.",
                )
            )
        buf.seek(0)
        table = pq.read_table(buf, filters=filter_expr)
        if int(table.nbytes) > max_uncompressed_bytes:
            return Result.fail(
                PayloadTooLargeError(
                    code="PARQUET_BOMB_DETECTED",
                    message=(
                        f"Decoded Parquet payload ({table.nbytes} bytes) exceeds "
                        f"safety ceiling ({max_uncompressed_bytes} bytes)."
                    ),
                    remediation_hint="Narrow query predicate or reject dictionary/RLE bomb payload.",
                )
            )
        return Result.ok(table)
    except (pa.ArrowException, OSError, ValueError) as exc:
        return Result.fail(
            UpstreamFailureError(
                code="MALFORMED_PARQUET",
                message=f"Failed to read Parquet payload: {exc}",
                remediation_hint="Inspect object integrity and SHA-256 digest.",
            )
        )


def _execute_duckdb_query(
    combined: pa.Table,
    *,
    view_name: str,
    sql: str,
    params: list[object],
    memory_limit: str,
    threads: int,
) -> pa.Table:
    with duckdb.connect(
        ":memory:",
        config={"memory_limit": memory_limit, "threads": threads},
    ) as conn:
        conn.register(view_name, combined)
        result_table: pa.Table = conn.sql(sql, params=params).to_arrow_table()
        return result_table


class DuckDbSilverQueryAdapter:
    """Async read-only DuckDB analytical query adapter with Parquet pushdown & compressed snippet support."""

    def __init__(
        self,
        storage: ObjectStoragePort,
        *,
        memory_limit: str = "512MB",
        threads: int = 2,
        max_total_decoded_bytes: int = MAX_UNCOMPRESSED_TABLE_BYTES,
    ) -> None:
        if max_total_decoded_bytes <= 0:
            raise ValueError("max_total_decoded_bytes must be positive")
        self._storage = storage
        self._memory_limit = memory_limit
        self._threads = max(1, threads)
        self._max_total_decoded_bytes = max_total_decoded_bytes

    async def _load_filtered_parquets(
        self,
        parquet_uris: tuple[str, ...],
        *,
        expected_schema: pa.Schema,
        filter_expr: pc.Expression | None,
    ) -> Result[pa.Table, DomainError]:
        if not parquet_uris:
            return Result.ok(empty_table(expected_schema))

        tables: list[pa.Table] = []
        cumulative_decoded_bytes = 0
        for uri in parquet_uris:
            remaining_budget = self._max_total_decoded_bytes - cumulative_decoded_bytes
            if remaining_budget <= 0:
                return Result.fail(
                    PayloadTooLargeError(
                        code="PARQUET_BOMB_DETECTED",
                        message=(
                            f"Cumulative decoded Parquet size exceeds query safety ceiling "
                            f"({self._max_total_decoded_bytes} bytes)."
                        ),
                        remediation_hint="Narrow the time range or meter_serial filter across fewer Parquet partitions.",
                    )
                )
            bytes_res = await self._storage.get_bytes(uri)
            if bytes_res.is_err:
                err = bytes_res.unwrap_err()
                if isinstance(err, ObjectNotFoundError):
                    return Result.fail(
                        NotFoundError(
                            code="PARQUET_OBJECT_NOT_FOUND",
                            message=err.message,
                            remediation_hint=err.remediation_hint,
                        )
                    )
                return Result.fail(err)
            decoded_res = await asyncio.to_thread(
                _read_filtered_parquet,
                bytes_res.unwrap(),
                filter_expr=filter_expr,
                max_uncompressed_bytes=remaining_budget,
            )
            if decoded_res.is_err:
                return decoded_res
            tbl = decoded_res.unwrap()
            if tbl.num_rows > 0:
                cumulative_decoded_bytes += int(tbl.nbytes)
                if cumulative_decoded_bytes > self._max_total_decoded_bytes:
                    return Result.fail(
                        PayloadTooLargeError(
                            code="PARQUET_BOMB_DETECTED",
                            message=(
                                f"Cumulative decoded Parquet size ({cumulative_decoded_bytes} bytes) "
                                f"exceeds query safety ceiling ({self._max_total_decoded_bytes} bytes)."
                            ),
                            remediation_hint="Narrow query filters to scan fewer rows.",
                        )
                    )
                tables.append(tbl)

        if not tables:
            return Result.ok(empty_table(expected_schema))
        if len(tables) == 1:
            return Result.ok(tables[0])
        try:
            combined = await asyncio.to_thread(pa.concat_tables, tables, promote_options="default")
        except (pa.ArrowException, ValueError) as exc:
            logger.exception("parquet_concat_failed", uri_count=len(tables))
            return Result.fail(
                UpstreamFailureError(
                    code="MALFORMED_PARQUET",
                    message=f"Failed to combine Parquet partitions: {exc}",
                    remediation_hint="Verify all queried Parquet partitions share compatible schemas.",
                )
            )
        return Result.ok(combined)

    async def query_silver(
        self,
        parquet_uris: tuple[str, ...],
        query_filter: SilverQueryFilter,
    ) -> Result[pa.Table, DomainError]:
        """Run a bounded parameterized read-only DuckDB query with PyArrow predicate pushdown."""
        if query_filter.measured_from_utc is not None and (
            query_filter.measured_from_utc.tzinfo is None
            or query_filter.measured_from_utc.utcoffset() is None
        ):
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="SilverQueryFilter.measured_from_utc must be timezone-aware UTC.",
                    remediation_hint="Attach explicit UTC timezone info to measured_from_utc.",
                )
            )
        if query_filter.measured_to_utc is not None and (
            query_filter.measured_to_utc.tzinfo is None
            or query_filter.measured_to_utc.utcoffset() is None
        ):
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="SilverQueryFilter.measured_to_utc must be timezone-aware UTC.",
                    remediation_hint="Attach explicit UTC timezone info to measured_to_utc.",
                )
            )

        arrow_exprs: list[pc.Expression] = []
        clauses: list[str] = []
        params: list[object] = []

        if query_filter.meter_serial is not None:
            arrow_exprs.append(pc.field("meter_serial") == query_filter.meter_serial)
            clauses.append("meter_serial = ?")
            params.append(query_filter.meter_serial)
        if query_filter.obis_code is not None:
            arrow_exprs.append(pc.field("obis_code") == query_filter.obis_code)
            clauses.append("obis_code = ?")
            params.append(query_filter.obis_code)
        if query_filter.source_batch_id is not None:
            arrow_exprs.append(pc.field("source_batch_id") == query_filter.source_batch_id)
            clauses.append("source_batch_id = ?")
            params.append(query_filter.source_batch_id)
        if query_filter.measured_from_utc is not None:
            arrow_exprs.append(pc.field("measured_at_utc") >= query_filter.measured_from_utc)
            clauses.append("measured_at_utc >= ?")
            params.append(query_filter.measured_from_utc)
        if query_filter.measured_to_utc is not None:
            arrow_exprs.append(pc.field("measured_at_utc") <= query_filter.measured_to_utc)
            clauses.append("measured_at_utc <= ?")
            params.append(query_filter.measured_to_utc)

        loaded_res = await self._load_filtered_parquets(
            parquet_uris,
            expected_schema=SILVER_READINGS_SCHEMA,
            filter_expr=_combine_expressions(arrow_exprs),
        )
        if loaded_res.is_err:
            return loaded_res
        combined = loaded_res.unwrap()
        if combined.num_rows == 0:
            return Result.ok(combined)

        limit = max(1, min(query_filter.limit, MAX_QUERY_LIMIT))
        offset = max(0, query_filter.offset)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = (
            f"SELECT * FROM silver_readings {where_sql} "
            "ORDER BY measured_at_utc ASC, meter_serial ASC, obis_code ASC "
            "LIMIT ? OFFSET ?"
        )
        params.extend([limit, offset])

        try:
            result_arrow = await asyncio.to_thread(
                _execute_duckdb_query,
                combined,
                view_name="silver_readings",
                sql=sql,
                params=params,
                memory_limit=self._memory_limit,
                threads=self._threads,
            )
        except duckdb.Error as exc:
            logger.exception("duckdb_silver_query_failed", uri_count=len(parquet_uris))
            return Result.fail(
                UpstreamFailureError(
                    code="ANALYTICS_QUERY_FAILED",
                    message=f"DuckDB Silver query failed: {exc}",
                    remediation_hint="Verify Silver dataset schema and narrow query bounds or memory_limit.",
                )
            )
        return Result.ok(result_arrow)

    async def query_quarantine(
        self,
        parquet_uris: tuple[str, ...],
        query_filter: QuarantineQueryFilter,
    ) -> Result[pa.Table, DomainError]:
        """Run a bounded parameterized read-only DuckDB query against Quarantine Parquet files."""
        arrow_exprs: list[pc.Expression] = []
        clauses: list[str] = []
        params: list[object] = []

        if query_filter.batch_id is not None:
            arrow_exprs.append(pc.field("batch_id") == query_filter.batch_id)
            clauses.append("batch_id = ?")
            params.append(query_filter.batch_id)
        if query_filter.meter_serial is not None:
            arrow_exprs.append(pc.field("meter_serial") == query_filter.meter_serial)
            clauses.append("meter_serial = ?")
            params.append(query_filter.meter_serial)
        if query_filter.reason_code is not None:
            arrow_exprs.append(pc.field("reason_code") == query_filter.reason_code)
            clauses.append("reason_code = ?")
            params.append(query_filter.reason_code)

        loaded_res = await self._load_filtered_parquets(
            parquet_uris,
            expected_schema=QUARANTINE_READINGS_SCHEMA,
            filter_expr=_combine_expressions(arrow_exprs),
        )
        if loaded_res.is_err:
            return loaded_res
        combined = loaded_res.unwrap()
        if combined.num_rows == 0:
            return Result.ok(combined)

        limit = max(1, min(query_filter.limit, MAX_QUERY_LIMIT))
        offset = max(0, query_filter.offset)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = (
            f"SELECT * FROM quarantine_readings {where_sql} ORDER BY row_index ASC LIMIT ? OFFSET ?"
        )
        params.extend([limit, offset])

        try:
            result_arrow = await asyncio.to_thread(
                _execute_duckdb_query,
                combined,
                view_name="quarantine_readings",
                sql=sql,
                params=params,
                memory_limit=self._memory_limit,
                threads=self._threads,
            )
        except duckdb.Error as exc:
            logger.exception("duckdb_quarantine_query_failed", uri_count=len(parquet_uris))
            return Result.fail(
                UpstreamFailureError(
                    code="ANALYTICS_QUERY_FAILED",
                    message=f"DuckDB Quarantine query failed: {exc}",
                    remediation_hint="Verify Quarantine dataset schema and narrow query bounds.",
                )
            )
        return Result.ok(result_arrow)

    async def fetch_raw_bronze_snippet(
        self,
        *,
        bronze_uri: str,
        raw_byte_offset: int,
        raw_byte_length: int,
    ) -> Result[str, DomainError]:
        """Fetch an exact raw vendor snippet from either uncompressed (O(1)) or .gz/.zst Bronze."""
        if raw_byte_offset < 0 or raw_byte_length < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_BYTE_RANGE",
                    message=(
                        f"Invalid Bronze byte range offset={raw_byte_offset}, "
                        f"length={raw_byte_length}."
                    ),
                    remediation_hint="Byte offset and length must be non-negative integers.",
                )
            )
        clamped_length = min(raw_byte_length, MAX_BRONZE_SNIPPET_BYTES)
        codec = StorageCodec.detect_from_uri(bronze_uri)

        if codec is CompressionCodec.NONE:
            range_res = await self._storage.get_byte_range(
                bronze_uri,
                offset=raw_byte_offset,
                length=clamped_length,
            )
            if range_res.is_err:
                err = range_res.unwrap_err()
                if isinstance(err, ObjectNotFoundError):
                    return Result.fail(
                        NotFoundError(
                            code="BRONZE_OBJECT_NOT_FOUND",
                            message=err.message,
                            remediation_hint=err.remediation_hint,
                        )
                    )
                return Result.fail(err)
            return Result.ok(range_res.unwrap().decode("utf-8", errors="replace"))

        target_end = raw_byte_offset + clamped_length
        if target_end > MAX_COMPRESSED_SNIPPET_SCAN_BYTES:
            return Result.fail(
                PayloadTooLargeError(
                    code="BRONZE_SNIPPET_OFFSET_TOO_DEEP",
                    message=(
                        f"Compressed Bronze offset {target_end} exceeds streaming scan cap "
                        f"({MAX_COMPRESSED_SNIPPET_SCAN_BYTES} bytes)."
                    ),
                    remediation_hint="Store Bronze files uncompressed or in seekable frames for deep O(1) offsets.",
                )
            )

        stream_res = await self._storage.open_read_stream(bronze_uri)
        if stream_res.is_err:
            err = stream_res.unwrap_err()
            if isinstance(err, ObjectNotFoundError):
                return Result.fail(
                    NotFoundError(
                        code="BRONZE_OBJECT_NOT_FOUND",
                        message=err.message,
                        remediation_hint=err.remediation_hint,
                    )
                )
            return Result.fail(err)

        collected = bytearray()
        cursor = 0
        raw_stream = stream_res.unwrap()
        decomp_iter = StorageCodec.iter_decompress_stream(
            raw_stream,
            codec,
            max_output_bytes=MAX_COMPRESSED_SNIPPET_SCAN_BYTES,
        )
        async with contextlib.aclosing(decomp_iter):
            async for chunk_res in decomp_iter:
                if chunk_res.is_err:
                    return Result.fail(chunk_res.unwrap_err())
                chunk = chunk_res.unwrap()
                chunk_start = cursor
                chunk_end = cursor + len(chunk)
                cursor = chunk_end
                if chunk_end <= raw_byte_offset:
                    continue
                slice_start = max(0, raw_byte_offset - chunk_start)
                slice_end = min(len(chunk), target_end - chunk_start)
                if slice_end > slice_start:
                    collected.extend(chunk[slice_start:slice_end])
                if cursor >= target_end:
                    break

        return Result.ok(bytes(collected).decode("utf-8", errors="replace"))
