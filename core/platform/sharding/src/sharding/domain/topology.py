"""Pure domain topology and routing DTOs for multi-tenant shard resolution."""

from __future__ import annotations

from dataclasses import dataclass
from typing import NewType

from sharding.domain.constants import (
    DatabaseShardStatus,
    ReadRouteDisposition,
    ReadTargetRole,
    ShardResolutionFailureReason,
    ShardResolutionStatus,
    ShardRoutingStrategy,
    TenantDirectoryStatus,
)

ReplicationWatermark = NewType("ReplicationWatermark", int)


@dataclass(frozen=True)
class ShardEndpointDTO:
    """Control-plane shard routing descriptor."""

    shard_id: str
    shard_name: str
    writer_dsn: str
    reader_dsn: str
    status: DatabaseShardStatus
    routing_strategy: ShardRoutingStrategy


@dataclass(frozen=True)
class VirtualBucketAssignmentDTO:
    """Contiguous [bucket_start, bucket_end] range assignment to a shard."""

    assignment_id: str
    app_slug: str
    bucket_start: int
    bucket_end: int
    shard_id: str


@dataclass(frozen=True)
class TenantDirectoryEntryDTO:
    """Canonical Control Plane tenant directory entry (present for all routing strategies)."""

    tenant_id: str
    app_slug: str
    root_org_unit_id: str
    shard_id: str
    status: TenantDirectoryStatus = TenantDirectoryStatus.ACTIVE


@dataclass(frozen=True)
class ShardResolutionOutcome:
    """First-class non-throwing shard resolution outcome."""

    status: ShardResolutionStatus
    endpoint: ShardEndpointDTO | None
    virtual_bucket: int | None = None
    reason: ShardResolutionFailureReason | None = None


@dataclass(frozen=True)
class ReadRouteDecisionDTO:
    """Deterministic CQRS read route produced by ReadConsistencyPolicyPort."""

    target_role: ReadTargetRole
    target_dsn: str
    pool_key: str
    disposition: ReadRouteDisposition = ReadRouteDisposition.REPLICA_SELECTED
    observed_watermark: ReplicationWatermark | None = None
