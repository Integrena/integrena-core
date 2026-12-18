"""L1 LRU+TTL-cached multi-tenant and cellular shard resolver (non-raising Result APIs)."""

from __future__ import annotations

import time
from collections.abc import Callable

import structlog

from seedwork import DomainError, NotFoundError, Result, TransientError
from sharding.domain.cellular_ring import VirtualBucketRing
from sharding.domain.constants import (
    DatabaseShardStatus,
    ShardResolutionFailureReason,
    ShardResolutionStatus,
)
from sharding.domain.context import validate_app_slug
from sharding.domain.topology import (
    ShardEndpointDTO,
    ShardResolutionOutcome,
    VirtualBucketAssignmentDTO,
)
from sharding.ports.shard_resolver_port import CellularShardResolverPort, TenantShardResolverPort
from sharding.ports.shard_topology_port import ShardTopologyRepositoryPort

logger = structlog.get_logger(__name__)


class TenantShardResolver(TenantShardResolverPort, CellularShardResolverPort):
    """Sub-millisecond L1 LRU+TTL shard resolver decoupled via ShardTopologyRepositoryPort."""

    def __init__(
        self,
        topology_repo: ShardTopologyRepositoryPort,
        app_slug: str,
        *,
        ttl_secs: float = 300.0,
        max_entries: int = 1000,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if ttl_secs <= 0.0:
            raise ValueError("ttl_secs must be strictly positive.")
        if max_entries <= 0:
            raise ValueError("max_entries must be strictly positive.")
        app_res = validate_app_slug(app_slug)
        if app_res.is_err:
            raise ValueError(app_res.unwrap_err().message)
        self._topology_repo = topology_repo
        self._app_slug = app_res.unwrap()
        self._ttl = float(ttl_secs)
        self._max_entries = max_entries
        self._clock = clock
        self._endpoint_cache: dict[str, tuple[ShardEndpointDTO, float]] = {}
        self._ring_cache: (
            tuple[VirtualBucketRing | None, float, ShardResolutionFailureReason | None] | None
        ) = None

    @property
    def app_slug(self) -> str:
        return self._app_slug

    def invalidate_tenant(self, tenant_id: str) -> None:
        """Evict cached shard assignment for ``tenant_id`` after live cutover."""
        self._endpoint_cache.pop(tenant_id.strip(), None)

    def invalidate_all(self) -> None:
        """Flush all L1 endpoint and cellular ring caches."""
        self._endpoint_cache.clear()
        self._ring_cache = None

    def _sweep(self, now: float) -> None:
        expired = [k for k, v in self._endpoint_cache.items() if v[1] <= now]
        for k in expired:
            del self._endpoint_cache[k]
        if len(self._endpoint_cache) > self._max_entries:
            ordered = sorted(self._endpoint_cache.items(), key=lambda item: item[1][1])
            for k, _ in ordered[: len(self._endpoint_cache) - self._max_entries]:
                del self._endpoint_cache[k]

    async def get_all_tenant_ids(self) -> tuple[str, ...]:
        """Return active tenant IDs registered for this application."""
        entries = await self._topology_repo.list_active_tenants(self._app_slug)
        return tuple(entry.tenant_id for entry in entries)

    async def resolve_shard(self, tenant_id: str) -> Result[tuple[str, str], DomainError]:
        """Resolve ``(shard_id, writer_dsn)`` cleanly using Result instead of exceptions."""
        outcome = await self.resolve_tenant_endpoint(tenant_id)
        if outcome.status is ShardResolutionStatus.RESOLVED and outcome.endpoint is not None:
            return Result.ok((outcome.endpoint.shard_id, outcome.endpoint.writer_dsn))
        if outcome.status is ShardResolutionStatus.WRITE_FENCED and outcome.endpoint is not None:
            return Result.fail(
                TransientError(
                    code="SHARD_WRITE_FENCED",
                    message=f"Target shard '{outcome.endpoint.shard_id}' is temporarily write-fenced for cutover.",
                    remediation_hint="Retry shortly once Control Plane cutover completes.",
                )
            )
        reason = (
            outcome.reason.value
            if outcome.reason is not None
            else ShardResolutionFailureReason.TENANT_UNMAPPED.value
        )
        return Result.fail(
            NotFoundError(
                code="TENANT_SHARD_NOT_FOUND",
                message=f"Unable to resolve active shard for tenant '{tenant_id}' ({reason}).",
                remediation_hint="Ensure tenant has an active shard binding in Control Plane topology.",
            )
        )

    async def resolve_tenant_endpoint(self, tenant_id: str) -> ShardResolutionOutcome:
        """Resolve full Writer + Reader shard endpoints with L1 TTL+LRU caching."""
        now = self._clock()
        self._sweep(now)
        tid = tenant_id.strip()

        cached = self._endpoint_cache.get(tid)
        if cached is not None and now < cached[1]:
            ep = cached[0]
            if ep.status is DatabaseShardStatus.INACTIVE:
                return ShardResolutionOutcome(
                    status=ShardResolutionStatus.NOT_FOUND,
                    endpoint=None,
                    reason=ShardResolutionFailureReason.SHARD_INACTIVE,
                )
            status = (
                ShardResolutionStatus.WRITE_FENCED
                if ep.status is DatabaseShardStatus.WRITE_FENCED
                else ShardResolutionStatus.RESOLVED
            )
            return ShardResolutionOutcome(status=status, endpoint=ep)

        endpoint = await self._topology_repo.get_tenant_shard_endpoint(tid, self._app_slug)
        if endpoint is None:
            logger.error("tenant_endpoint_not_found", tenant_id=tid, app_slug=self._app_slug)
            return ShardResolutionOutcome(
                status=ShardResolutionStatus.NOT_FOUND,
                endpoint=None,
                reason=ShardResolutionFailureReason.TENANT_UNMAPPED,
            )
        if endpoint.status is DatabaseShardStatus.INACTIVE:
            logger.error(
                "tenant_endpoint_shard_inactive",
                tenant_id=tid,
                shard_id=endpoint.shard_id,
                app_slug=self._app_slug,
            )
            return ShardResolutionOutcome(
                status=ShardResolutionStatus.NOT_FOUND,
                endpoint=None,
                reason=ShardResolutionFailureReason.SHARD_INACTIVE,
            )

        self._endpoint_cache[tid] = (endpoint, now + self._ttl)
        self._sweep(now)
        out_status = (
            ShardResolutionStatus.WRITE_FENCED
            if endpoint.status is DatabaseShardStatus.WRITE_FENCED
            else ShardResolutionStatus.RESOLVED
        )
        logger.info(
            "tenant_endpoint_resolved",
            tenant_id=tid,
            app_slug=self._app_slug,
            shard_id=endpoint.shard_id,
            status=out_status.value,
        )
        return ShardResolutionOutcome(status=out_status, endpoint=endpoint)

    async def _get_or_load_ring(
        self,
        now: float,
    ) -> tuple[VirtualBucketRing | None, ShardResolutionFailureReason | None]:
        if self._ring_cache is not None and now < self._ring_cache[1]:
            return self._ring_cache[0], self._ring_cache[2]

        pairs = await self._topology_repo.list_virtual_bucket_assignments_for_app(self._app_slug)
        if not pairs:
            self._ring_cache = (None, now + self._ttl, None)
            return None, None

        assignments: list[VirtualBucketAssignmentDTO] = []
        shards_by_id: dict[str, ShardEndpointDTO] = {}
        for assignment_dto, endpoint_dto in pairs:
            assignments.append(assignment_dto)
            if assignment_dto.shard_id not in shards_by_id:
                shards_by_id[assignment_dto.shard_id] = endpoint_dto

        try:
            ring = VirtualBucketRing.from_assignments(
                assignments=assignments,
                shards_by_id=shards_by_id,
            )
        except ValueError as exc:
            logger.error(
                "virtual_bucket_ring_topology_invalid",
                app_slug=self._app_slug,
                error=str(exc),
            )
            self._ring_cache = (
                None,
                now + self._ttl,
                ShardResolutionFailureReason.RING_TOPOLOGY_INVALID,
            )
            return None, ShardResolutionFailureReason.RING_TOPOLOGY_INVALID

        self._ring_cache = (ring, now + self._ttl, None)
        logger.info(
            "virtual_bucket_ring_compiled",
            app_slug=self._app_slug,
            range_count=len(assignments),
            shard_count=len(shards_by_id),
        )
        return ring, None

    async def resolve_subject_endpoint(
        self,
        tenant_id: str,
        subject_key: str,
        *,
        for_write: bool = False,
    ) -> ShardResolutionOutcome:
        """Resolve subject via 4,096-bucket ring when configured, else tenant shard."""
        now = self._clock()
        ring, err = await self._get_or_load_ring(now)
        if err is not None:
            return ShardResolutionOutcome(
                status=ShardResolutionStatus.NOT_FOUND,
                endpoint=None,
                reason=err,
            )
        if ring is not None:
            return (
                ring.resolve_subject_for_write(subject_key)
                if for_write
                else ring.resolve_subject(subject_key)
            )
        return await self.resolve_tenant_endpoint(tenant_id)
