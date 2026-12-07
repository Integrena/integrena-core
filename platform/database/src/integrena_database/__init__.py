"""Single-Tenant Utility Cell PostgreSQL database foundation, ORM schema, and explicit repositories."""

from integrena_database.bulk_ingestor import (
    BulkRecordIngestorPort,
    BulkScalarValue,
    SqlAlchemyBulkRecordIngestor,
    validate_sql_identifier,
)
from integrena_database.constants import (
    MAX_PG_IDENTIFIER_LENGTH,
    PartitionCadence,
    PartitionDetachStatus,
)
from integrena_database.exceptions import (
    DatabaseConfigurationError,
    DatabaseError,
    DuplicateEntityError,
    ForeignKeyViolationError,
)
from integrena_database.interceptors import (
    PostgresErrorCodes,
    extract_postgres_error_metadata,
    intercept_db_errors,
)
from integrena_database.models import (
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
from integrena_database.provider import DatabaseProvider, get_async_engine
from integrena_database.repositories import (
    SqlAlchemyBatchManifestRepository,
    SqlAlchemyMeterAssetRepository,
    batch_manifest_to_domain,
    batch_manifest_to_record,
    meter_asset_to_domain,
    meter_asset_to_record,
)
from integrena_database.uow import BaseSqlAlchemyUnitOfWork
from integrena_database.utils import (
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
    "DatabaseConfigurationError",
    "DatabaseError",
    "DatabaseProvider",
    "DeliveryLedgerRecord",
    "DuplicateEntityError",
    "ExtractionJobRecord",
    "ExtractionSliceRecord",
    "ForeignKeyViolationError",
    "MeterAssetRecord",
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
