"""Unit tests for L1 TTL-cached TenantShardResolver against InMemoryShardTopologyRepository."""

from __future__ import annotations

import pytest

from sharding.application.tenant_shard_resolver import TenantShardResolver
from sharding.domain.constants import (
    DatabaseShardStatus,
    ShardResolutionFailureReason,
    ShardResolutionStatus,
    ShardRoutingStrategy,
    TenantDirectoryStatus,
)
from sharding.domain.topology import ShardEndpointDTO
from sharding.testing.fakes import InMemoryShardTopologyRepository


class _ControllableClock:
    def __init__(self, initial: float = 100.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now


def _shard(
    shard_id: str, status: DatabaseShardStatus = DatabaseShardStatus.ACTIVE
) -> ShardEndpointDTO:
    return ShardEndpointDTO(
        shard_id=shard_id,
        shard_name=shard_id,
        writer_dsn=f"postgresql+asyncpg://u:p@localhost:5432/{shard_id}",
        reader_dsn=f"postgresql+asyncpg://u:p@localhost:5432/{shard_id}",
        status=status,
        routing_strategy=ShardRoutingStrategy.TENANT_REGISTRY,
    )


@pytest.mark.unit
async def test_shard_resolver_caches_active_tenant_until_ttl_expires() -> None:
    repo = InMemoryShardTopologyRepository()
    repo.register_shard(_shard("shard-1"))
    repo.register_tenant(tenant_id="t-1", app_slug="platform", shard_id="shard-1")
    clock = _ControllableClock(100.0)
    resolver = TenantShardResolver(
        topology_repo=repo,
        app_slug="platform",
        ttl_secs=30.0,
        clock=clock,
    )

    first = await resolver.resolve_tenant_endpoint("t-1")
    assert first.status is ShardResolutionStatus.RESOLVED
    assert first.endpoint is not None and first.endpoint.shard_id == "shard-1"
    queries_after_first = repo.query_count

    repo.register_tenant(
        tenant_id="t-1",
        app_slug="platform",
        shard_id="shard-1",
        status=TenantDirectoryStatus.SUSPENDED,
    )
    repo.bindings.pop(("t-1", "platform"), None)
    cached = await resolver.resolve_tenant_endpoint("t-1")
    assert cached.status is ShardResolutionStatus.RESOLVED
    assert repo.query_count == queries_after_first

    clock.now = 131.0
    refreshed = await resolver.resolve_tenant_endpoint("t-1")
    assert refreshed.status is ShardResolutionStatus.NOT_FOUND
    assert refreshed.reason is ShardResolutionFailureReason.TENANT_UNMAPPED


@pytest.mark.unit
async def test_shard_resolver_flags_write_fenced_shard_status() -> None:
    repo = InMemoryShardTopologyRepository()
    repo.register_shard(_shard("shard-2", status=DatabaseShardStatus.WRITE_FENCED))
    repo.register_tenant(tenant_id="t-fenced", app_slug="platform", shard_id="shard-2")
    resolver = TenantShardResolver(topology_repo=repo, app_slug="platform")
    outcome = await resolver.resolve_tenant_endpoint("t-fenced")
    assert outcome.status is ShardResolutionStatus.WRITE_FENCED
    assert outcome.endpoint is not None and outcome.endpoint.shard_id == "shard-2"


@pytest.mark.unit
async def test_shard_resolver_returns_not_found_for_unknown_tenant() -> None:
    repo = InMemoryShardTopologyRepository()
    resolver = TenantShardResolver(topology_repo=repo, app_slug="platform")
    res = await resolver.resolve_shard("unknown-tenant")
    assert res.is_err
    assert res.unwrap_err().code == "TENANT_SHARD_NOT_FOUND"


@pytest.mark.unit
async def test_shard_resolver_invalidates_cached_tenant() -> None:
    repo = InMemoryShardTopologyRepository()
    repo.register_shard(_shard("shard-a"))
    repo.register_shard(_shard("shard-b"))
    repo.register_tenant(tenant_id="t-mig", app_slug="platform", shard_id="shard-a")
    resolver = TenantShardResolver(topology_repo=repo, app_slug="platform", ttl_secs=60.0)
    assert (await resolver.resolve_tenant_endpoint("t-mig")).endpoint == repo.shards["shard-a"]

    repo.register_tenant(tenant_id="t-mig", app_slug="platform", shard_id="shard-b")
    resolver.invalidate_tenant("t-mig")
    after = await resolver.resolve_tenant_endpoint("t-mig")
    assert after.endpoint == repo.shards["shard-b"]
