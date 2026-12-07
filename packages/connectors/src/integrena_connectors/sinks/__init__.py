"""Swappable cloud-agnostic Silver dataset sinks and DuckDB read-only query adapter."""

from integrena_connectors.sinks.clickhouse_sink import ClickHouseSilverSink
from integrena_connectors.sinks.composite_sink import CompositeSilverSink
from integrena_connectors.sinks.duckdb_query import DuckDbSilverQueryAdapter
from integrena_connectors.sinks.iceberg_sink import (
    IcebergCatalogFactoryPort,
    IcebergRestConfig,
    IcebergRestSilverSink,
)
from integrena_connectors.sinks.parquet_sink import ParquetSilverSink

__all__ = [
    "ClickHouseSilverSink",
    "CompositeSilverSink",
    "DuckDbSilverQueryAdapter",
    "IcebergCatalogFactoryPort",
    "IcebergRestConfig",
    "IcebergRestSilverSink",
    "ParquetSilverSink",
]
