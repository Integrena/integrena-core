"""Canonical PyArrow schemas, SCD-2 asset snapshot schema, and bomb-guarded Arrow/Parquet codecs."""

from __future__ import annotations

import io
from collections.abc import Sequence
from decimal import Decimal
from typing import Literal

import pyarrow as pa
import pyarrow.ipc as pa_ipc
import pyarrow.parquet as pq

from energy.entities.models import MeterAssetVeeSnapshot
from seedwork import DomainError, PayloadTooLargeError, Result, ValidationError

MAX_ARROW_IPC_BYTES = 200 * 1024 * 1024  # 200 MiB compressed wire guard
MAX_UNCOMPRESSED_TABLE_BYTES = 512 * 1024 * 1024  # 512 MiB decoded Arrow bomb guard

ParquetCompression = Literal["gzip", "brotli", "lz4", "zstd", "snappy", "none"]

RAW_PARSED_SCHEMA: pa.Schema = pa.schema(
    (
        pa.field("row_index", pa.int64(), nullable=False),
        pa.field("meter_serial", pa.string(), nullable=True),
        pa.field("service_point_id", pa.string(), nullable=True),
        pa.field("profile_type", pa.string(), nullable=False),
        pa.field("obis_code", pa.string(), nullable=True),
        pa.field("raw_captured_at", pa.string(), nullable=True),
        pa.field("raw_measured_at", pa.string(), nullable=True),
        pa.field("interval_minutes", pa.int32(), nullable=True),
        pa.field("raw_value", pa.string(), nullable=True),
        pa.field("unit", pa.string(), nullable=True),
        pa.field("revision", pa.int32(), nullable=False),
        pa.field("status_word", pa.int64(), nullable=False),
        pa.field("reading_reason", pa.int32(), nullable=True),
        pa.field("data_source", pa.int32(), nullable=True),
        pa.field("voltage_v", pa.float64(), nullable=True),
        pa.field("vendor_quality_flag", pa.string(), nullable=True),
        pa.field("raw_byte_offset", pa.int64(), nullable=False),
        pa.field("raw_byte_length", pa.int32(), nullable=False),
        pa.field("parse_error_code", pa.string(), nullable=True),
        pa.field("parse_error_detail", pa.string(), nullable=True),
    )
)

SILVER_READINGS_SCHEMA: pa.Schema = pa.schema(
    (
        pa.field("meter_serial", pa.string(), nullable=False),
        pa.field("service_point_id", pa.string(), nullable=True),
        pa.field("premise_id", pa.string(), nullable=True),
        pa.field("feeder_id", pa.string(), nullable=True),
        pa.field("transformer_id", pa.string(), nullable=True),
        pa.field("profile_type", pa.string(), nullable=False),
        pa.field("obis_code", pa.string(), nullable=False),
        pa.field("reading_kind", pa.string(), nullable=False),
        pa.field("tariff_tier", pa.int32(), nullable=False),
        pa.field("captured_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("measured_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("interval_start_utc", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("local_timestamp", pa.string(), nullable=False),
        pa.field("is_dst_transition", pa.bool_(), nullable=False),
        pa.field("value", pa.decimal128(18, 6), nullable=False),
        pa.field("raw_value", pa.decimal128(18, 6), nullable=False),
        pa.field("consumption_delta", pa.decimal128(18, 6), nullable=True),
        pa.field("multiplier", pa.decimal128(18, 6), nullable=False),
        pa.field("unit", pa.string(), nullable=False),
        pa.field("revision", pa.int32(), nullable=False),
        pa.field("status_word", pa.int64(), nullable=False),
        pa.field("reading_reason", pa.int32(), nullable=True),
        pa.field("data_source", pa.int32(), nullable=True),
        pa.field("voltage_v", pa.float64(), nullable=True),
        pa.field("quality_flag", pa.string(), nullable=False),
        pa.field("source_hes", pa.string(), nullable=False),
        pa.field("source_batch_id", pa.string(), nullable=False),
        pa.field("original_batch_id", pa.string(), nullable=True),
        pa.field("raw_byte_offset", pa.int64(), nullable=False),
        pa.field("raw_byte_length", pa.int32(), nullable=False),
    )
)

QUARANTINE_READINGS_SCHEMA: pa.Schema = pa.schema(
    (
        pa.field("batch_id", pa.string(), nullable=False),
        pa.field("original_batch_id", pa.string(), nullable=True),
        pa.field("hes_vendor", pa.string(), nullable=False),
        pa.field("hes_endpoint_key", pa.string(), nullable=False),
        pa.field("bronze_uri", pa.string(), nullable=False),
        pa.field("row_index", pa.int64(), nullable=False),
        pa.field("meter_serial", pa.string(), nullable=True),
        pa.field("service_point_id", pa.string(), nullable=True),
        pa.field("profile_type", pa.string(), nullable=False),
        pa.field("obis_code", pa.string(), nullable=True),
        pa.field("raw_captured_at", pa.string(), nullable=True),
        pa.field("raw_measured_at", pa.string(), nullable=True),
        pa.field("interval_minutes", pa.int32(), nullable=True),
        pa.field("raw_value", pa.string(), nullable=True),
        pa.field("unit", pa.string(), nullable=True),
        pa.field("revision", pa.int32(), nullable=False),
        pa.field("status_word", pa.int64(), nullable=False),
        pa.field("reading_reason", pa.int32(), nullable=True),
        pa.field("data_source", pa.int32(), nullable=True),
        pa.field("voltage_v", pa.float64(), nullable=True),
        pa.field("vendor_quality_flag", pa.string(), nullable=True),
        pa.field("reason_code", pa.string(), nullable=False),
        pa.field("reason_detail", pa.string(), nullable=False),
        pa.field("remediation_hint", pa.string(), nullable=False),
        pa.field("raw_byte_offset", pa.int64(), nullable=False),
        pa.field("raw_byte_length", pa.int32(), nullable=False),
        pa.field("quarantined_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
    )
)

METER_ASSET_SNAPSHOT_SCHEMA: pa.Schema = pa.schema(
    (
        pa.field("meter_serial", pa.string(), nullable=False),
        pa.field("service_point_id", pa.string(), nullable=True),
        pa.field("premise_id", pa.string(), nullable=True),
        pa.field("feeder_id", pa.string(), nullable=True),
        pa.field("transformer_id", pa.string(), nullable=True),
        pa.field("iana_timezone", pa.string(), nullable=False),
        pa.field("multiplier", pa.decimal128(18, 6), nullable=False),
        pa.field("register_digits", pa.int32(), nullable=False),
        pa.field("is_solar_bidirectional", pa.bool_(), nullable=False),
        pa.field("effective_from_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("effective_to_utc", pa.timestamp("us", tz="UTC"), nullable=True),
    )
)


def empty_table(schema: pa.Schema) -> pa.Table:
    """Construct a typed zero-row PyArrow Table matching the given schema."""
    return pa.Table.from_arrays(
        [pa.array([], type=field.type) for field in schema],
        schema=schema,
    )


def meter_assets_to_arrow_table(assets: Sequence[MeterAssetVeeSnapshot]) -> pa.Table:
    """Convert SCD-2 MeterAssetVeeSnapshot projections into a compact Arrow snapshot table.

    ``service_point_id`` / ``premise_id`` Arrow columns carry upstream business codes
    (``service_point_code`` / ``premise_code``) so Silver Parquet never stores surrogate IDs.
    """
    if not assets:
        return empty_table(METER_ASSET_SNAPSHOT_SCHEMA)
    q6 = Decimal("0.000001")
    return pa.Table.from_arrays(
        [
            pa.array([a.meter_serial for a in assets], type=pa.string()),
            pa.array([a.service_point_code for a in assets], type=pa.string()),
            pa.array([a.premise_code for a in assets], type=pa.string()),
            pa.array([a.feeder_id for a in assets], type=pa.string()),
            pa.array([a.transformer_id for a in assets], type=pa.string()),
            pa.array([a.iana_timezone for a in assets], type=pa.string()),
            pa.array([a.multiplier.quantize(q6) for a in assets], type=pa.decimal128(18, 6)),
            pa.array([a.register_digits for a in assets], type=pa.int32()),
            pa.array([a.is_solar_bidirectional for a in assets], type=pa.bool_()),
            pa.array([a.effective_from_utc for a in assets], type=pa.timestamp("us", tz="UTC")),
            pa.array([a.effective_to_utc for a in assets], type=pa.timestamp("us", tz="UTC")),
        ],
        schema=METER_ASSET_SNAPSHOT_SCHEMA,
    )


def table_to_arrow_ipc_stream(table: pa.Table) -> bytes:
    """Serialize a PyArrow Table into a zero-copy Arrow IPC Stream buffer (FORMAT ArrowStream)."""
    sink = pa.BufferOutputStream()
    with pa_ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return bytes(sink.getvalue().to_pybytes())


def arrow_ipc_stream_to_table(
    buffer: bytes,
    *,
    max_bytes: int = MAX_ARROW_IPC_BYTES,
    max_uncompressed_bytes: int = MAX_UNCOMPRESSED_TABLE_BYTES,
) -> Result[pa.Table, DomainError]:
    """Deserialize an Arrow IPC Stream buffer batch-by-batch with wire & decoded size guards."""
    if max_bytes <= 0 or max_uncompressed_bytes <= 0:
        return Result.fail(
            ValidationError(
                code="INVALID_DECODE_LIMIT",
                message="max_bytes and max_uncompressed_bytes must be positive.",
                remediation_hint="Configure positive byte limits for Arrow IPC decoding.",
            )
        )
    if len(buffer) > max_bytes:
        return Result.fail(
            PayloadTooLargeError(
                code="ARROW_IPC_SIZE_EXCEEDED",
                message=f"Arrow IPC stream size {len(buffer)} exceeds limit {max_bytes} bytes.",
                remediation_hint="Split incoming Arrow IPC payloads into smaller micro-batches.",
            )
        )
    try:
        batches: list[pa.RecordBatch] = []
        decoded_bytes = 0
        with pa_ipc.open_stream(io.BytesIO(buffer)) as reader:
            schema = reader.schema
            for batch in reader:
                decoded_bytes += int(batch.nbytes)
                if decoded_bytes > max_uncompressed_bytes:
                    return Result.fail(
                        PayloadTooLargeError(
                            code="ARROW_IPC_BOMB_DETECTED",
                            message=(
                                f"Decoded Arrow IPC payload ({decoded_bytes} bytes) exceeds "
                                f"limit ({max_uncompressed_bytes} bytes)."
                            ),
                            remediation_hint="Reject oversized or compressed-bomb Arrow IPC stream.",
                        )
                    )
                batches.append(batch)
        if not batches:
            return Result.ok(empty_table(schema))
        return Result.ok(pa.Table.from_batches(batches, schema=schema))
    except (pa.ArrowException, OSError, ValueError) as exc:
        return Result.fail(
            ValidationError(
                code="MALFORMED_ARROW_IPC",
                message=f"Failed to decode Arrow IPC stream: {exc}",
                remediation_hint="Verify producer emitted a valid Arrow IPC stream (not IPC file format).",
            )
        )


def table_to_parquet_bytes(
    table: pa.Table,
    *,
    compression: ParquetCompression = "zstd",
) -> bytes:
    """Serialize a PyArrow Table to compressed Parquet bytes in memory."""
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, compression=compression)
    return bytes(sink.getvalue().to_pybytes())


def parquet_bytes_to_table(
    data: bytes,
    *,
    max_uncompressed_bytes: int = MAX_UNCOMPRESSED_TABLE_BYTES,
) -> Result[pa.Table, DomainError]:
    """Deserialize Parquet bytes into a PyArrow Table after inspecting footer size for bombs."""
    if max_uncompressed_bytes <= 0:
        return Result.fail(
            ValidationError(
                code="INVALID_DECODE_LIMIT",
                message="max_uncompressed_bytes must be positive.",
                remediation_hint="Configure a positive byte limit for Parquet decoding.",
            )
        )
    if not data.startswith(b"PAR1"):
        return Result.fail(
            ValidationError(
                code="MALFORMED_PARQUET",
                message="Invalid Parquet payload: missing 'PAR1' magic header.",
                remediation_hint="Verify the Bronze or Silver object is a valid Parquet file.",
            )
        )
    try:
        pf = pq.ParquetFile(io.BytesIO(data))
        metadata = pf.metadata
        uncompressed_total = sum(
            int(metadata.row_group(i).total_byte_size) for i in range(metadata.num_row_groups)
        )
        if uncompressed_total > max_uncompressed_bytes:
            return Result.fail(
                PayloadTooLargeError(
                    code="PARQUET_BOMB_DETECTED",
                    message=(
                        f"Parquet uncompressed row-group size ({uncompressed_total} bytes) "
                        f"exceeds safety ceiling ({max_uncompressed_bytes} bytes)."
                    ),
                    remediation_hint="Stream this Parquet file via iter_batches or reject suspected bomb.",
                )
            )
        batches: list[pa.RecordBatch] = []
        decoded_bytes = 0
        for batch in pf.iter_batches(batch_size=8192):
            decoded_bytes += int(batch.nbytes)
            if decoded_bytes > max_uncompressed_bytes:
                return Result.fail(
                    PayloadTooLargeError(
                        code="PARQUET_BOMB_DETECTED",
                        message=(
                            f"Decoded Parquet payload ({decoded_bytes} bytes) exceeds "
                            f"safety ceiling ({max_uncompressed_bytes} bytes)."
                        ),
                        remediation_hint="Reject dictionary-encoded or RLE decompression bomb.",
                    )
                )
            batches.append(batch)
        if not batches:
            return Result.ok(empty_table(pf.schema_arrow))
        return Result.ok(pa.Table.from_batches(batches, schema=pf.schema_arrow))
    except (pa.ArrowException, OSError, ValueError) as exc:
        return Result.fail(
            ValidationError(
                code="MALFORMED_PARQUET",
                message=f"Failed to read Parquet bytes: {exc}",
                remediation_hint="Inspect object integrity and SHA-256 digest.",
            )
        )
