"""PyArrow schemas, SCD-2 asset snapshot helpers, and bomb-guarded columnar serialization."""

from energy.logic.vee.schemas.arrow_schemas import (
    MAX_ARROW_IPC_BYTES,
    MAX_UNCOMPRESSED_TABLE_BYTES,
    METER_ASSET_SNAPSHOT_SCHEMA,
    QUARANTINE_READINGS_SCHEMA,
    RAW_PARSED_SCHEMA,
    SILVER_READINGS_SCHEMA,
    ParquetCompression,
    arrow_ipc_stream_to_table,
    empty_table,
    meter_assets_to_arrow_table,
    parquet_bytes_to_table,
    table_to_arrow_ipc_stream,
    table_to_parquet_bytes,
)

__all__ = [
    "MAX_ARROW_IPC_BYTES",
    "MAX_UNCOMPRESSED_TABLE_BYTES",
    "METER_ASSET_SNAPSHOT_SCHEMA",
    "QUARANTINE_READINGS_SCHEMA",
    "RAW_PARSED_SCHEMA",
    "SILVER_READINGS_SCHEMA",
    "ParquetCompression",
    "arrow_ipc_stream_to_table",
    "empty_table",
    "meter_assets_to_arrow_table",
    "parquet_bytes_to_table",
    "table_to_arrow_ipc_stream",
    "table_to_parquet_bytes",
]
