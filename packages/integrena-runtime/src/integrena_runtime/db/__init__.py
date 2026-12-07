"""PostgreSQL database foundation, OLAP ClickHouse adapter, ORM schema, and explicit repositories."""

from integrena_runtime.db.bulk_ingestor import (
    BulkRecordIngestorPort,
    BulkScalarValue,
    SqlAlchemyBulkRecordIngestor,
    validate_sql_identifier,
)
from integrena_runtime.db.constants import (
    MAX_PG_IDENTIFIER_LENGTH,
    PartitionCadence,
    PartitionDetachStatus,
)
from integrena_runtime.db.exceptions import (
    DatabaseConfigurationError,
    DatabaseError,
    DuplicateEntityError,
    ForeignKeyViolationError,
)
from integrena_runtime.db.interceptors import (
    PostgresErrorCodes,
    extract_postgres_error_metadata,
    intercept_db_errors,
)
from integrena_runtime.db.models import (
    AuditLogRecord,
    Base,
    BatchManifestRecord,
    DeliveryLedgerRecord,
    ExtractionJobRecord,
    ExtractionSliceRecord,
    MeterAssetRecord,
    OutageRecordOrm,
    ReplayLedgerRecord,
    TraceEventRecord,
)
from integrena_runtime.db.olap import (
    ClickHouseHttpAdapter,
    OlapClientPort,
    OlapConnectionError,
    OlapError,
    OlapQueryError,
)
from integrena_runtime.db.provider import DatabaseProvider, get_async_engine
from integrena_runtime.db.repositories import (
    SqlAlchemyBatchManifestRepository,
    SqlAlchemyMeterAssetRepository,
    batch_manifest_to_domain,
    batch_manifest_to_record,
    meter_asset_to_domain,
    meter_asset_to_record,
)
from integrena_runtime.db.uow import BaseSqlAlchemyUnitOfWork
from integrena_runtime.db.utils import (
    build_maintenance_dsn,
    extract_database_name,
    is_postgres_dsn,
    normalize_to_asyncpg,
    normalize_to_standard_postgres,
    pgbouncer_transaction_connect_args,
    rewrite_dsn_to_test_db,
)

__all__ = [
    "MAX_PG_IDENTIFIER_LENGTH",
    "AuditLogRecord",
    "Base",
    "BaseSqlAlchemyUnitOfWork",
    "BatchManifestRecord",
    "BulkRecordIngestorPort",
    "BulkScalarValue",
    "ClickHouseHttpAdapter",
    "DatabaseConfigurationError",
    "DatabaseError",
    "DatabaseProvider",
    "DeliveryLedgerRecord",
    "DuplicateEntityError",
    "ExtractionJobRecord",
    "ExtractionSliceRecord",
    "ForeignKeyViolationError",
    "MeterAssetRecord",
    "OlapClientPort",
    "OlapConnectionError",
    "OlapError",
    "OlapQueryError",
    "OutageRecordOrm",
    "PartitionCadence",
    "PartitionDetachStatus",
    "PostgresErrorCodes",
    "ReplayLedgerRecord",
    "SqlAlchemyBatchManifestRepository",
    "SqlAlchemyBulkRecordIngestor",
    "SqlAlchemyMeterAssetRepository",
    "TraceEventRecord",
    "batch_manifest_to_domain",
    "batch_manifest_to_record",
    "build_maintenance_dsn",
    "extract_database_name",
    "extract_postgres_error_metadata",
    "get_async_engine",
    "intercept_db_errors",
    "is_postgres_dsn",
    "meter_asset_to_domain",
    "meter_asset_to_record",
    "normalize_to_asyncpg",
    "normalize_to_standard_postgres",
    "pgbouncer_transaction_connect_args",
    "rewrite_dsn_to_test_db",
    "validate_sql_identifier",
]
