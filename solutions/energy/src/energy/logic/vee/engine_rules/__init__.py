"""Vectorized Pre-VEE engine, DST disambiguation, register rollover, and feeder outage clustering."""

from energy.logic.vee.engine_rules.engine import PolarsPreVeeEngine
from energy.logic.vee.engine_rules.outage_cluster import FeederOutageClusterer
from energy.logic.vee.engine_rules.policy import (
    BatchAccountingCounts,
    DstAmbiguousPolicy,
    FeederOutageCluster,
    OutageClusteringPolicy,
    PreVeeResult,
    VeePolicy,
)
from energy.logic.vee.engine_rules.rollover import (
    RegisterRolloverDelta,
    compute_register_delta,
    register_modulus,
)
from energy.logic.vee.engine_rules.timezone_dst import (
    ResolvedTimestamp,
    resolve_timestamp,
)

__all__ = [
    "BatchAccountingCounts",
    "DstAmbiguousPolicy",
    "FeederOutageCluster",
    "FeederOutageClusterer",
    "OutageClusteringPolicy",
    "PolarsPreVeeEngine",
    "PreVeeResult",
    "RegisterRolloverDelta",
    "ResolvedTimestamp",
    "VeePolicy",
    "compute_register_delta",
    "register_modulus",
    "resolve_timestamp",
]
