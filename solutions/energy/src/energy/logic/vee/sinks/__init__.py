"""Swappable cloud-agnostic Silver dataset sinks and DuckDB read-only query adapter."""

from energy.logic.vee.sinks.clickhouse_sink import ClickHouseSilverSink
from energy.logic.vee.sinks.composite_sink import CompositeSilverSink
from energy.logic.vee.sinks.duckdb_query import DuckDbSilverQueryAdapter
from energy.logic.vee.sinks.iceberg_sink import (
    IcebergCatalogFactoryPort,
    IcebergRestConfig,
    IcebergRestSilverSink,
)
from energy.logic.vee.sinks.parquet_sink import ParquetSilverSink

__all__ = [
    "ClickHouseSilverSink",
    "CompositeSilverSink",
    "DuckDbSilverQueryAdapter",
    "IcebergCatalogFactoryPort",
    "IcebergRestConfig",
    "IcebergRestSilverSink",
    "ParquetSilverSink",
]
