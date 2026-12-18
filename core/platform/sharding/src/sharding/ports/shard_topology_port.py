"""Outbound Ports for querying Control Plane shard topology and active tenant directories."""

from __future__ import annotations

from typing import Protocol

from sharding.domain.topology import (
    ShardEndpointDTO,
    TenantDirectoryEntryDTO,
    VirtualBucketAssignmentDTO,
)


class ShardTopologyRepositoryPort(Protocol):
    """DTO-first outbound Port encapsulating Control Plane shard topology lookups."""

    async def list_active_tenants(
        self,
        app_slug: str,
        *,
        shard_id: str | None = None,
    ) -> tuple[TenantDirectoryEntryDTO, ...]:
        """Return active tenant directory entries for ``app_slug`` (optionally filtered by shard)."""
        ...

    async def list_active_shards(self) -> tuple[ShardEndpointDTO, ...]:
        """Return active/replicating shards registered in the Control Plane."""
        ...

    async def get_tenant_shard_endpoint(
        self,
        tenant_id: str,
        app_slug: str,
    ) -> ShardEndpointDTO | None:
        """Return mapped ``ShardEndpointDTO`` for ``(tenant_id, app_slug)`` or ``None``."""
        ...

    async def list_virtual_bucket_assignments_for_app(
        self,
        app_slug: str,
    ) -> tuple[tuple[VirtualBucketAssignmentDTO, ShardEndpointDTO], ...]:
        """Return ordered ``(VirtualBucketAssignmentDTO, ShardEndpointDTO)`` pairs."""
        ...
