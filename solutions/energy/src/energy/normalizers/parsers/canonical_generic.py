"""Streaming parser for canonical Integrena Parquet (zero to_pydict), JSON/NDJSON, and CSV."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from typing import BinaryIO

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from energy.entities.models import (
    ProfileType,
    QualityFlag,
)
from energy.logic.vee.ports.parsers import StreamPayloadLimitExceededError
from energy.logic.vee.ports.storage import BatchIngestContext
from energy.logic.vee.schemas.arrow_schemas import (
    MAX_UNCOMPRESSED_TABLE_BYTES,
    RAW_PARSED_SCHEMA,
)
from energy.normalizers.parsers._batch_builder import (
    DEFAULT_IMPORT_OBIS,
    CsvRowSpan,
    JsonByteSpan,
    RawParsedRow,
    chunk_rows,
    coerce_optional_float,
    coerce_optional_int,
    coerce_optional_str,
    first_present,
    iter_csv_stream_spans,
    iter_json_stream_spans,
    make_malformed_row,
    map_vendor_quality,
    peek_stream_prefix,
    resolve_profile_type,
    validate_parse_stream_inputs,
)
from seedwork import DomainError, PayloadTooLargeError, Result, ValidationError

GENERIC_VENDOR_KEY = "canonical"

_VALID_PROFILE_TYPES: list[str] = [p.value for p in ProfileType]
_VALID_QUALITY_FLAGS: list[str] = [q.value for q in QualityFlag]


def _pl_col_or_lit(
    df: pl.DataFrame,
    names: tuple[str, ...],
    dtype: pl.DataType,
    *,
    default_scalar: object = None,
) -> pl.Expr:
    for name in names:
        if name in df.columns:
            expr = pl.col(name).cast(dtype, strict=False)
            if default_scalar is not None:
                expr = expr.fill_null(pl.lit(default_scalar, dtype=dtype))
            return expr
    return pl.lit(default_scalar, dtype=dtype)


class CanonicalGenericParser:
    """Streaming BinaryIO parser for Integrena canonical Parquet, JSON/NDJSON, and CSV."""

    def __init__(
        self,
        *,
        max_uncompressed_parquet_bytes: int = MAX_UNCOMPRESSED_TABLE_BYTES,
    ) -> None:
        if max_uncompressed_parquet_bytes <= 0:
            raise ValueError("max_uncompressed_parquet_bytes must be positive")
        self._max_uncompressed_parquet_bytes = max_uncompressed_parquet_bytes

    @property
    def vendor_key(self) -> str:
        return GENERIC_VENDOR_KEY

    def parse_stream(
        self,
        stream: BinaryIO,
        context: BatchIngestContext,
        *,
        chunk_size: int = 50_000,
    ) -> Result[Iterator[pa.RecordBatch], DomainError]:
        input_err = validate_parse_stream_inputs(stream, chunk_size=chunk_size)
        if input_err is not None:
            return Result.fail(input_err)

        prefix = peek_stream_prefix(stream, 2048)
        if not prefix or not prefix.strip():
            return Result.ok(iter(()))

        if prefix.startswith(b"PAR1"):
            return self._parse_parquet_stream(stream, context, chunk_size=chunk_size)

        stripped = prefix.lstrip(b"\xef\xbb\xbf \t\r\n")
        if stripped.startswith((b"[", b"{")):
            json_res = iter_json_stream_spans(stream)
            if json_res.is_err:
                return Result.fail(json_res.unwrap_err())
            return Result.ok(
                chunk_rows(
                    self._iter_json_rows(json_res.unwrap(), context),
                    chunk_size=chunk_size,
                )
            )

        csv_res = iter_csv_stream_spans(stream)
        if csv_res.is_err:
            return Result.fail(csv_res.unwrap_err())
        return Result.ok(
            chunk_rows(
                self._iter_csv_rows(csv_res.unwrap(), context),
                chunk_size=chunk_size,
            )
        )

    def _parse_parquet_stream(
        self,
        stream: BinaryIO,
        context: BatchIngestContext,
        *,
        chunk_size: int,
    ) -> Result[Iterator[pa.RecordBatch], DomainError]:
        stream.seek(0)
        try:
            pf = pq.ParquetFile(stream)
            metadata = pf.metadata
            uncompressed_total = sum(
                int(metadata.row_group(i).total_byte_size) for i in range(metadata.num_row_groups)
            )
            if uncompressed_total > self._max_uncompressed_parquet_bytes:
                return Result.fail(
                    PayloadTooLargeError(
                        code="PARQUET_BOMB_DETECTED",
                        message=(
                            f"Parquet uncompressed row-group size ({uncompressed_total} bytes) "
                            f"exceeds safety ceiling ({self._max_uncompressed_parquet_bytes} bytes)."
                        ),
                        remediation_hint="Split oversized Parquet payload or reject suspected decompression bomb.",
                    )
                )
        except (pa.ArrowException, OSError, ValueError) as exc:
            return Result.fail(
                ValidationError(
                    code="MALFORMED_PARQUET",
                    message=f"Failed to open Parquet stream: {exc}",
                    remediation_hint="Verify the Bronze Parquet file integrity.",
                )
            )

        max_bytes = self._max_uncompressed_parquet_bytes

        def _iter_batches() -> Iterator[pa.RecordBatch]:
            row_offset = 0
            decoded_bytes = 0
            effective_batch_size = min(chunk_size, 8192)
            for batch in pf.iter_batches(batch_size=effective_batch_size):
                decoded_bytes += int(batch.nbytes)
                if decoded_bytes > max_bytes:
                    raise StreamPayloadLimitExceededError(
                        f"PARQUET_BOMB_DETECTED: Decoded Parquet payload ({decoded_bytes} bytes) "
                        f"exceeds safety ceiling ({max_bytes} bytes).",
                        code="PARQUET_BOMB_DETECTED",
                    )
                n = batch.num_rows
                if n == 0:
                    continue
                df_obj = pl.from_arrow(batch)
                if not isinstance(df_obj, pl.DataFrame):
                    raise TypeError("Expected Polars DataFrame from PyArrow RecordBatch.")

                meas_expr = _pl_col_or_lit(
                    df_obj,
                    ("measured_at", "measured_at_utc", "interval_end_utc", "timestamp"),
                    pl.String(),
                )
                cap_expr = _pl_col_or_lit(
                    df_obj,
                    ("captured_at", "captured_at_utc"),
                    pl.String(),
                )
                raw_profile_expr = (
                    _pl_col_or_lit(
                        df_obj,
                        ("profile_type",),
                        pl.String(),
                    )
                    .str.strip_chars()
                    .str.to_uppercase()
                )
                norm_profile_expr = (
                    pl.when(raw_profile_expr.is_in(_VALID_PROFILE_TYPES))
                    .then(raw_profile_expr)
                    .otherwise(pl.lit(context.default_profile_type.value, dtype=pl.String))
                )

                raw_quality_expr = _pl_col_or_lit(
                    df_obj,
                    ("quality_flag",),
                    pl.String(),
                ).str.strip_chars()
                norm_quality_expr = (
                    pl.when(raw_quality_expr.is_null() | (raw_quality_expr == ""))
                    .then(pl.lit(QualityFlag.VALIDATED.value, dtype=pl.String))
                    .when(raw_quality_expr.str.to_uppercase().is_in(_VALID_QUALITY_FLAGS))
                    .then(raw_quality_expr.str.to_uppercase())
                    .otherwise(pl.lit(QualityFlag.RAW_UNVALIDATED.value, dtype=pl.String))
                )

                projected_df = df_obj.select(
                    pl.int_range(row_offset, row_offset + n, dtype=pl.Int64).alias("row_index"),
                    _pl_col_or_lit(
                        df_obj,
                        ("meter_serial", "source_meter_id"),
                        pl.String(),
                        default_scalar=context.default_meter_serial,
                    ).alias("meter_serial"),
                    _pl_col_or_lit(df_obj, ("service_point_id",), pl.String()).alias(
                        "service_point_id"
                    ),
                    norm_profile_expr.alias("profile_type"),
                    _pl_col_or_lit(
                        df_obj,
                        ("obis_code",),
                        pl.String(),
                        default_scalar=DEFAULT_IMPORT_OBIS,
                    ).alias("obis_code"),
                    pl.coalesce([cap_expr, meas_expr]).alias("raw_captured_at"),
                    meas_expr.alias("raw_measured_at"),
                    _pl_col_or_lit(df_obj, ("interval_minutes",), pl.Int32()).alias(
                        "interval_minutes"
                    ),
                    _pl_col_or_lit(df_obj, ("value", "kwh_delivered"), pl.String()).alias(
                        "raw_value"
                    ),
                    _pl_col_or_lit(df_obj, ("unit",), pl.String(), default_scalar="kWh").alias(
                        "unit"
                    ),
                    _pl_col_or_lit(df_obj, ("revision",), pl.Int32(), default_scalar=0).alias(
                        "revision"
                    ),
                    _pl_col_or_lit(df_obj, ("status_word",), pl.Int64(), default_scalar=0).alias(
                        "status_word"
                    ),
                    _pl_col_or_lit(df_obj, ("reading_reason",), pl.Int32()).alias("reading_reason"),
                    _pl_col_or_lit(df_obj, ("data_source",), pl.Int32()).alias("data_source"),
                    _pl_col_or_lit(df_obj, ("voltage_v", "voltage_avg"), pl.Float64()).alias(
                        "voltage_v"
                    ),
                    norm_quality_expr.alias("vendor_quality_flag"),
                    pl.lit(0, dtype=pl.Int64).alias("raw_byte_offset"),
                    pl.lit(0, dtype=pl.Int32).alias("raw_byte_length"),
                    pl.lit(None, dtype=pl.String).alias("parse_error_code"),
                    pl.lit(None, dtype=pl.String).alias("parse_error_detail"),
                )
                row_offset += n
                projected_table = projected_df.to_arrow().cast(RAW_PARSED_SCHEMA)
                yield from projected_table.to_batches(max_chunksize=chunk_size)

        return Result.ok(_iter_batches())

    def _iter_json_rows(
        self,
        spans: Iterator[JsonByteSpan],
        context: BatchIngestContext,
    ) -> Iterator[RawParsedRow]:
        for span in spans:
            if span.decode_error is not None or not isinstance(span.value, Mapping):
                yield make_malformed_row(
                    context=context,
                    byte_offset=span.byte_offset,
                    byte_length=span.byte_length,
                    detail=span.decode_error or "Canonical JSON row is not an object.",
                )
                continue
            lowered: dict[str, object] = {str(k).lower(): v for k, v in span.value.items()}
            yield self._map_row(lowered, context, span.byte_offset, span.byte_length)

    def _iter_csv_rows(
        self,
        spans: Iterator[CsvRowSpan],
        context: BatchIngestContext,
    ) -> Iterator[RawParsedRow]:
        for span in spans:
            if span.error is not None or span.mapping is None:
                yield make_malformed_row(
                    context=context,
                    byte_offset=span.byte_offset,
                    byte_length=span.byte_length,
                    detail=span.error or "Malformed canonical CSV row.",
                )
                continue
            yield self._map_row(span.mapping, context, span.byte_offset, span.byte_length)

    def _map_row(
        self,
        payload: Mapping[str, object],
        context: BatchIngestContext,
        byte_offset: int,
        byte_length: int,
    ) -> RawParsedRow:
        meter_serial = (
            coerce_optional_str(first_present(payload, "meter_serial", "source_meter_id"))
            or context.default_meter_serial
        )
        service_point_id = coerce_optional_str(first_present(payload, "service_point_id"))
        raw_measured = coerce_optional_str(
            first_present(
                payload, "measured_at", "measured_at_utc", "interval_end_utc", "timestamp"
            )
        )
        raw_captured = coerce_optional_str(first_present(payload, "captured_at", "captured_at_utc"))
        raw_value = coerce_optional_str(first_present(payload, "value", "kwh_delivered"))
        rev = coerce_optional_int(first_present(payload, "revision"))
        sw = coerce_optional_int(first_present(payload, "status_word"))
        return RawParsedRow(
            meter_serial=meter_serial,
            service_point_id=service_point_id,
            profile_type=resolve_profile_type(
                first_present(payload, "profile_type"), context.default_profile_type
            ),
            obis_code=coerce_optional_str(first_present(payload, "obis_code"))
            or DEFAULT_IMPORT_OBIS,
            raw_captured_at=raw_captured if raw_captured is not None else raw_measured,
            raw_measured_at=raw_measured,
            interval_minutes=coerce_optional_int(first_present(payload, "interval_minutes")),
            raw_value=raw_value,
            unit=coerce_optional_str(first_present(payload, "unit")) or "kWh",
            revision=rev if rev is not None else 0,
            status_word=sw if sw is not None else 0,
            reading_reason=coerce_optional_int(first_present(payload, "reading_reason")),
            data_source=coerce_optional_int(first_present(payload, "data_source")),
            voltage_v=coerce_optional_float(first_present(payload, "voltage_v", "voltage_avg")),
            vendor_quality_flag=map_vendor_quality(
                first_present(payload, "quality_flag"),
                {},
                missing_default=QualityFlag.VALIDATED,
            ),
            raw_byte_offset=byte_offset,
            raw_byte_length=byte_length,
        )
