"""Concrete production adapters for the Energy Operations Cockpit API."""

from api.adapters.cell_manifests import load_cell_authz_directory
from api.adapters.cert_health import (
    CertInspectionResult,
    RepositoryConnectionHealthAdapter,
    inspect_pem_cert_bytes,
    inspect_pem_cert_file,
)
from api.adapters.object_storage_factory import build_object_storage_from_settings
from api.adapters.pipeline_catalog import (
    DeclarativePipelineCatalogAdapter,
    default_utility_pipeline_specs,
)
from api.adapters.quarantine_query import (
    ParquetQuarantineQueryAdapter,
    remediation_hint_for_quarantine_code,
)
from api.adapters.replay_processors import (
    BronzeReplayProcessor,
    QuarantineReplayProcessor,
    SilverEgressReplayProcessor,
    SourceRefetchReplayProcessor,
    build_default_stage_processors,
)
from api.adapters.silver_query import ParquetSilverQueryAdapter
from api.adapters.sqlalchemy_connections import (
    DatabaseProviderConnectionStore,
    DatabaseProviderOAuth2TokenStore,
    DatabaseProviderRawEventStore,
    DatabaseProviderSyncRunStore,
)
from api.adapters.sqlalchemy_ops_store import SqlAlchemyOpsStore
from api.adapters.sqlalchemy_replay_ledger import DatabaseProviderReplayLedgerAdapter
from api.adapters.temporal_ops import ReplayKind, TemporalOpsAdapter

__all__ = [
    "BronzeReplayProcessor",
    "CertInspectionResult",
    "DatabaseProviderConnectionStore",
    "DatabaseProviderOAuth2TokenStore",
    "DatabaseProviderRawEventStore",
    "DatabaseProviderReplayLedgerAdapter",
    "DatabaseProviderSyncRunStore",
    "DeclarativePipelineCatalogAdapter",
    "ParquetQuarantineQueryAdapter",
    "ParquetSilverQueryAdapter",
    "QuarantineReplayProcessor",
    "ReplayKind",
    "RepositoryConnectionHealthAdapter",
    "SilverEgressReplayProcessor",
    "SourceRefetchReplayProcessor",
    "SqlAlchemyOpsStore",
    "TemporalOpsAdapter",
    "build_default_stage_processors",
    "build_object_storage_from_settings",
    "default_utility_pipeline_specs",
    "inspect_pem_cert_bytes",
    "inspect_pem_cert_file",
    "load_cell_authz_directory",
    "remediation_hint_for_quarantine_code",
]
