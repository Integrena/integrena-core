"""Mypy-checked in-memory Port fakes for sharding unit and integration tests (zero mocks)."""

from __future__ import annotations

from seedwork import ConflictError, DomainError, NotFoundError, Result, ValidationError
from sharding.domain.constants import DatabaseShardStatus, TenantDirectoryStatus
from sharding.domain.topology import (
    ShardEndpointDTO,
    TenantDirectoryEntryDTO,
    VirtualBucketAssignmentDTO,
)
from sharding.ports.shard_topology_port import ShardTopologyRepositoryPort
from webhooks import WebhookIngressDirectoryPort, WebhookTenantBindingDto


class InMemoryShardTopologyRepository(ShardTopologyRepositoryPort):
    """Typed in-memory Control Plane shard topology repository (zero mocks)."""

    def __init__(self) -> None:
        self.shards: dict[str, ShardEndpointDTO] = {}
        self.tenants: dict[tuple[str, str], TenantDirectoryEntryDTO] = {}
        self.bindings: dict[tuple[str, str], str] = {}
        self.buckets: dict[str, list[VirtualBucketAssignmentDTO]] = {}
        self.query_count: int = 0

    def register_shard(self, shard: ShardEndpointDTO) -> None:
        self.shards[shard.shard_id] = shard

    def register_tenant(
        self,
        *,
        tenant_id: str,
        app_slug: str,
        shard_id: str,
        root_org_unit_id: str | None = None,
        status: TenantDirectoryStatus = TenantDirectoryStatus.ACTIVE,
    ) -> None:
        key = (tenant_id, app_slug)
        self.tenants[key] = TenantDirectoryEntryDTO(
            tenant_id=tenant_id,
            app_slug=app_slug,
            root_org_unit_id=root_org_unit_id or f"org_{tenant_id}",
            shard_id=shard_id,
            status=status,
        )
        self.bindings[key] = shard_id

    def set_bucket_assignments(
        self,
        app_slug: str,
        assignments: list[VirtualBucketAssignmentDTO],
    ) -> None:
        self.buckets[app_slug] = list(assignments)

    async def list_active_tenants(
        self,
        app_slug: str,
        *,
        shard_id: str | None = None,
    ) -> tuple[TenantDirectoryEntryDTO, ...]:
        self.query_count += 1
        return tuple(
            entry
            for (_tid, entry_app), entry in sorted(self.tenants.items())
            if entry_app == app_slug
            and entry.status is TenantDirectoryStatus.ACTIVE
            and (shard_id is None or entry.shard_id == shard_id)
        )

    async def list_active_shards(self) -> tuple[ShardEndpointDTO, ...]:
        self.query_count += 1
        return tuple(
            s
            for s in self.shards.values()
            if s.status in (DatabaseShardStatus.ACTIVE, DatabaseShardStatus.REPLICATING)
        )

    async def get_tenant_shard_endpoint(
        self,
        tenant_id: str,
        app_slug: str,
    ) -> ShardEndpointDTO | None:
        self.query_count += 1
        key = (tenant_id, app_slug)
        shard_id = self.bindings.get(key)
        if shard_id is None:
            entry = self.tenants.get(key)
            if entry is None or entry.status is not TenantDirectoryStatus.ACTIVE:
                return None
            shard_id = entry.shard_id
        return self.shards.get(shard_id)

    async def list_virtual_bucket_assignments_for_app(
        self,
        app_slug: str,
    ) -> tuple[tuple[VirtualBucketAssignmentDTO, ShardEndpointDTO], ...]:
        self.query_count += 1
        pairs: list[tuple[VirtualBucketAssignmentDTO, ShardEndpointDTO]] = []
        for assignment in sorted(self.buckets.get(app_slug, ()), key=lambda a: a.bucket_start):
            endpoint = self.shards.get(assignment.shard_id)
            if endpoint is not None:
                pairs.append((assignment, endpoint))
        return tuple(pairs)


class InMemoryWebhookIngressDirectory(WebhookIngressDirectoryPort):
    """Typed in-memory global webhook slug -> tenant directory (zero mocks)."""

    def __init__(self) -> None:
        self.bindings: dict[str, WebhookTenantBindingDto] = {}

    async def resolve_slug(
        self, endpoint_slug: str
    ) -> Result[WebhookTenantBindingDto | None, DomainError]:
        clean = endpoint_slug.strip()
        if not clean:
            return Result.fail(
                ValidationError(
                    code="INVALID_WEBHOOK_SLUG",
                    message="endpoint_slug must be non-empty.",
                    remediation_hint="Provide non-empty slug.",
                )
            )
        return Result.ok(self.bindings.get(clean))

    async def reserve_slug(
        self,
        *,
        endpoint_slug: str,
        tenant_id: str,
        app_slug: str,
        is_active: bool = True,
    ) -> Result[WebhookTenantBindingDto, DomainError]:
        existing = self.bindings.get(endpoint_slug)
        if existing is not None and existing.tenant_id != tenant_id:
            return Result.fail(
                ConflictError(
                    code="WEBHOOK_SLUG_ALREADY_RESERVED",
                    message=f"Slug '{endpoint_slug}' already reserved.",
                    remediation_hint="Choose another slug.",
                )
            )
        dto = WebhookTenantBindingDto(
            endpoint_slug=endpoint_slug,
            tenant_id=tenant_id,
            app_slug=app_slug,
            is_active=is_active,
        )
        self.bindings[endpoint_slug] = dto
        return Result.ok(dto)

    async def set_slug_active(
        self,
        *,
        endpoint_slug: str,
        tenant_id: str,
        is_active: bool,
    ) -> Result[bool, DomainError]:
        existing = self.bindings.get(endpoint_slug)
        if existing is None or existing.tenant_id != tenant_id:
            return Result.fail(
                NotFoundError(
                    code="WEBHOOK_SLUG_NOT_FOUND",
                    message=f"Slug '{endpoint_slug}' not found for tenant.",
                    remediation_hint="Reserve slug before toggling.",
                )
            )
        self.bindings[endpoint_slug] = WebhookTenantBindingDto(
            endpoint_slug=existing.endpoint_slug,
            tenant_id=existing.tenant_id,
            app_slug=existing.app_slug,
            is_active=is_active,
        )
        return Result.ok(True)

    async def release_slug(
        self,
        *,
        endpoint_slug: str,
        tenant_id: str,
    ) -> Result[bool, DomainError]:
        existing = self.bindings.get(endpoint_slug)
        if existing is None or existing.tenant_id != tenant_id:
            return Result.ok(False)
        del self.bindings[endpoint_slug]
        return Result.ok(True)
