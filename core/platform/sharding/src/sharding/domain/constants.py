"""Multi-tenant cellular topology constants, status machines, and wire headers."""

from __future__ import annotations

from enum import StrEnum
from typing import Final

VIRTUAL_BUCKET_RING_SIZE: Final[int] = 4096
TEMPORAL_TENANT_HEADER: Final[str] = "x-integrena-tenant-id"
TEMPORAL_TENANT_SEARCH_ATTRIBUTE: Final[str] = "TenantId"


class DatabaseShardStatus(StrEnum):
    """Lifecycle and live-cutover state machine for multi-tenant database shards."""

    ACTIVE = "active"
    REPLICATING = "replicating"
    WRITE_FENCED = "write_fenced"
    INACTIVE = "inactive"


class ShardRoutingStrategy(StrEnum):
    """Deterministic shard routing topology configured per shard or application."""

    TENANT_REGISTRY = "tenant_registry"
    VIRTUAL_BUCKET_RING = "virtual_bucket_ring"


class ReadTargetRole(StrEnum):
    """Physical PostgreSQL role targeted by a read consistency policy."""

    READER = "reader"
    WRITER = "writer"


class ShardResolutionStatus(StrEnum):
    """First-class outcome status for shard resolution without exception control flow."""

    RESOLVED = "resolved"
    NOT_FOUND = "not_found"
    WRITE_FENCED = "write_fenced"


class ShardResolutionFailureReason(StrEnum):
    """Strongly-typed failure reasons for `ShardResolutionOutcome`."""

    TENANT_UNMAPPED = "tenant_unmapped"
    SHARD_INACTIVE = "shard_inactive"
    BUCKET_UNMAPPED_OR_INACTIVE = "bucket_unmapped_or_inactive"
    CUTOVER_WRITE_FENCE = "shard_undergoing_cutover_write_fence"
    RING_TOPOLOGY_INVALID = "ring_topology_invalid"


class ReadRouteDisposition(StrEnum):
    """Semantic CQRS read-routing disposition."""

    REPLICA_SELECTED = "replica_selected"
    PRIMARY_SELECTED = "primary_selected"
    CAUSAL_WRITER_FALLBACK = "causal_writer_fallback"
    CAUSAL_BULKHEAD_DEGRADED = "causal_bulkhead_degraded"


class TenantDirectoryStatus(StrEnum):
    """Tenant lifecycle status tracked in the Control Plane shard directory."""

    ACTIVE = "active"
    SUSPENDED = "suspended"
    EXPORTING = "exporting"
