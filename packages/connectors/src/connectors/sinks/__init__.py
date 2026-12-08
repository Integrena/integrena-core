"""Swappable cloud-agnostic Silver dataset sinks and DuckDB read-only query adapter."""

from connectors.sinks.clickhouse_sink import ClickHouseSilverSink
from connectors.sinks.composite_sink import CompositeSilverSink
from connectors.sinks.duckdb_query import DuckDbSilverQueryAdapter
from connectors.sinks.iceberg_sink import (
    IcebergCatalogFactoryPort,
    IcebergRestConfig,
    IcebergRestSilverSink,
)
from connectors.sinks.parquet_sink import ParquetSilverSink

__all__ = [
    "ClickHouseSilverSink",
    "CompositeSilverSink",
    "DuckDbSilverQueryAdapter",
    "IcebergCatalogFactoryPort",
    "IcebergRestConfig",
    "IcebergRestSilverSink",
    "ParquetSilverSink",
]
