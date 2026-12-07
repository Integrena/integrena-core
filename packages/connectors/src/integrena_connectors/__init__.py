"""Cloud-agnostic concrete connectors implementing integrena-ami & integrena-canonical ports.

Subpackages:
- ``integrena_connectors.storage`` (Obstore, FileSystem object storage adapters)
- ``integrena_connectors.parsers`` (ZONOS, Landis+Gyr, Itron, Siemens, CanonicalGeneric parsers)
- ``integrena_connectors.sinks`` (Parquet, PyIceberg REST, ClickHouse, Composite, DuckDB query)
- ``integrena_connectors.olap`` (ClickHouse HTTP / ArrowStream OLAP client)
"""

from integrena_connectors.parsers import default_vendor_parser_registry

__all__ = [
    "default_vendor_parser_registry",
]
