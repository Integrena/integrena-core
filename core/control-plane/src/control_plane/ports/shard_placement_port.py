"""Hexagonal Outbound Port decoupling Control Plane from sharding database schema."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

from control_plane.domain import (
    BucketRangeSpec,
    ShardPlacementStrategy,
    ShardRegistrationSpec,
    ShardState,
    TenantRoutingStatus,
)
from seedwork import DomainError, Result


class ShardPlacementPort(Protocol):
    """Manages shard registry, ring buckets, and per-tenant shard bindings."""

    async def register_shard(
        self,
        *,
        shard_id: str,
        shard_name: str,
        writer_dsn: str,
        reader_dsn: str,
        routing_strategy: ShardPlacementStrategy,
        status: ShardState,
    ) -> Result[ShardRegistrationSpec, DomainError]: ...

    async def get_shard(self, shard_id: str) -> ShardRegistrationSpec | None: ...

    async def list_shards(self) -> tuple[ShardRegistrationSpec, ...]: ...

    async def assign_virtual_buckets(
        self,
        *,
        app_slug: str,
        ranges: Sequence[BucketRangeSpec],
    ) -> Result[tuple[BucketRangeSpec, ...], DomainError]: ...

    async def bind_tenant_to_shard(
        self,
        *,
        tenant_id: str,
        app_slug: str,
        root_org_unit_id: str,
        shard_id: str,
        tenant_status: TenantRoutingStatus = TenantRoutingStatus.ACTIVE,
        binding_status: ShardState = ShardState.ACTIVE,
    ) -> Result[None, DomainError]: ...

    async def update_tenant_routing_state(
        self,
        *,
        tenant_id: str,
        tenant_status: TenantRoutingStatus,
        binding_status: ShardState,
    ) -> Result[None, DomainError]: ...


__all__ = ["ShardPlacementPort"]
