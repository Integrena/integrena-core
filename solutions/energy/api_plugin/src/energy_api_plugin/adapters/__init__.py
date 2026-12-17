"""Energy API plugin infrastructure adapters (OpsStore, Parquet query, Temporal, Replay)."""

from __future__ import annotations

from energy_api_plugin.adapters.energy_temporal_ops import (
    DEFAULT_PROGRESS_QUERY_NAME,
    EnergyTemporalOpsAdapter,
    ReplayKind,
)
from energy_api_plugin.adapters.quarantine_query import (
    MAX_UNCOMPRESSED_QUARANTINE_BYTES,
    ParquetQuarantineQueryAdapter,
    remediation_hint_for_quarantine_code,
)
from energy_api_plugin.adapters.replay_processors import (
    BronzeReplayProcessor,
    QuarantineReplayProcessor,
    SilverEgressReplayProcessor,
    SourceRefetchReplayProcessor,
    build_energy_stage_processors,
)
from energy_api_plugin.adapters.silver_query import ParquetSilverQueryAdapter
from energy_api_plugin.adapters.sqlalchemy_energy_ops_store import SqlAlchemyEnergyOpsStore

__all__ = [
    "DEFAULT_PROGRESS_QUERY_NAME",
    "MAX_UNCOMPRESSED_QUARANTINE_BYTES",
    "BronzeReplayProcessor",
    "EnergyTemporalOpsAdapter",
    "ParquetQuarantineQueryAdapter",
    "ParquetSilverQueryAdapter",
    "QuarantineReplayProcessor",
    "ReplayKind",
    "SilverEgressReplayProcessor",
    "SourceRefetchReplayProcessor",
    "SqlAlchemyEnergyOpsStore",
    "build_energy_stage_processors",
    "remediation_hint_for_quarantine_code",
]
