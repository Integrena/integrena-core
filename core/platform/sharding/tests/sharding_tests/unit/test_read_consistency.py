"""Unit tests for CQRS read-consistency policies and writer fallback bulkheads."""

from __future__ import annotations

import pytest

from sharding.application.read_consistency_policies import (
    CausalWatermarkPolicy,
    EventualReplicaPolicy,
    InMemoryReplicaWatermarkStore,
    StrictPrimaryPolicy,
    TokenBucketWriterFallbackBulkhead,
)
from sharding.domain.constants import (
    DatabaseShardStatus,
    ReadRouteDisposition,
    ReadTargetRole,
    ShardRoutingStrategy,
)
from sharding.domain.topology import ReplicationWatermark, ShardEndpointDTO


class _FakeClock:
    def __init__(self, initial: float = 1000.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now


def _sample_endpoint() -> ShardEndpointDTO:
    return ShardEndpointDTO(
        shard_id="s1",
        shard_name="Shard 1",
        writer_dsn="postgresql+asyncpg://u:p@localhost:5432/w",
        reader_dsn="postgresql+asyncpg://u:p@localhost:5432/r",
        status=DatabaseShardStatus.ACTIVE,
        routing_strategy=ShardRoutingStrategy.TENANT_REGISTRY,
    )


@pytest.mark.unit
def test_strict_primary_policy_always_selects_writer() -> None:
    decision = StrictPrimaryPolicy().select_route(
        _sample_endpoint(),
        watermark_probe=None,
        fallback_bulkhead=TokenBucketWriterFallbackBulkhead(),
    )
    assert decision.target_role is ReadTargetRole.WRITER
    assert decision.disposition is ReadRouteDisposition.PRIMARY_SELECTED
    assert decision.target_dsn.endswith("/w")


@pytest.mark.unit
def test_eventual_replica_policy_selects_reader() -> None:
    watermarks = InMemoryReplicaWatermarkStore()
    watermarks.record_watermark("s1", ReplicationWatermark(42))
    decision = EventualReplicaPolicy().select_route(
        _sample_endpoint(),
        watermark_probe=watermarks,
        fallback_bulkhead=TokenBucketWriterFallbackBulkhead(),
    )
    assert decision.target_role is ReadTargetRole.READER
    assert decision.disposition is ReadRouteDisposition.REPLICA_SELECTED
    assert decision.observed_watermark == ReplicationWatermark(42)


@pytest.mark.unit
def test_causal_watermark_policy_routes_writer_until_replica_catches_up() -> None:
    clock = _FakeClock(500.0)
    watermarks = InMemoryReplicaWatermarkStore()
    watermarks.record_watermark("s1", ReplicationWatermark(50))
    bulkhead = TokenBucketWriterFallbackBulkhead(capacity=1, refill_per_second=0.1, clock=clock)
    policy = CausalWatermarkPolicy(ReplicationWatermark(100))

    behind = policy.select_route(
        _sample_endpoint(),
        watermark_probe=watermarks,
        fallback_bulkhead=bulkhead,
    )
    assert behind.target_role is ReadTargetRole.WRITER
    assert behind.disposition is ReadRouteDisposition.CAUSAL_WRITER_FALLBACK

    degraded = policy.select_route(
        _sample_endpoint(),
        watermark_probe=watermarks,
        fallback_bulkhead=bulkhead,
    )
    assert degraded.target_role is ReadTargetRole.READER
    assert degraded.disposition is ReadRouteDisposition.CAUSAL_BULKHEAD_DEGRADED

    watermarks.record_watermark("s1", ReplicationWatermark(120))
    caught_up = policy.select_route(
        _sample_endpoint(),
        watermark_probe=watermarks,
        fallback_bulkhead=bulkhead,
    )
    assert caught_up.target_role is ReadTargetRole.READER
    assert caught_up.disposition is ReadRouteDisposition.REPLICA_SELECTED
    assert caught_up.observed_watermark == ReplicationWatermark(120)
