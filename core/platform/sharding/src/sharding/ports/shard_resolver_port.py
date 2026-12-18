"""Abstract Ports for Multi-Tenant and Cellular Shard Resolution."""

from __future__ import annotations

from typing import Protocol

from seedwork import DomainError, Result
from sharding.domain.topology import ShardResolutionOutcome


class TenantShardResolverPort(Protocol):
    """Abstract Port for resolving ``(shard_id, writer_dsn)`` tenant assignments."""

    async def get_all_tenant_ids(self) -> tuple[str, ...]:
        """Fetch all active tenant IDs registered for this application."""
        ...

    async def resolve_shard(self, tenant_id: str) -> Result[tuple[str, str], DomainError]:
        """Resolve ``tenant_id`` to ``(shard_id, writer_dsn)`` safely via Result."""
        ...


class CellularShardResolverPort(Protocol):
    """First-class CQRS and Cellular shard resolution Port returning structured outcomes."""

    async def resolve_tenant_endpoint(self, tenant_id: str) -> ShardResolutionOutcome:
        """Resolve full Writer + Reader shard endpoints for a tenant without raising."""
        ...

    async def resolve_subject_endpoint(
        self,
        tenant_id: str,
        subject_key: str,
        *,
        for_write: bool = False,
    ) -> ShardResolutionOutcome:
        """Resolve shard endpoint via 4,096-bucket ring with tenant registry fallback."""
        ...
