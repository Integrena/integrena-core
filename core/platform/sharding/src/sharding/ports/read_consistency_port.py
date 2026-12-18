"""Ports for CQRS read-consistency policies, replica watermark probes, and fallback bulkheads."""

from __future__ import annotations

from typing import Protocol

from sharding.domain.topology import (
    ReadRouteDecisionDTO,
    ReplicationWatermark,
    ShardEndpointDTO,
)


class ReplicaWatermarkProbePort(Protocol):
    """Records and reads monotonic causal replication watermarks per shard."""

    def record_watermark(self, shard_id: str, watermark: ReplicationWatermark) -> None: ...

    def get_cached_watermark(self, shard_id: str) -> ReplicationWatermark | None: ...


class WriterFallbackBulkheadPort(Protocol):
    """Per-shard rate limiter capping read-your-own-writes fallback onto Primary Writers."""

    def try_acquire_writer_fallback(self, shard_id: str) -> bool: ...


class ReadConsistencyPolicyPort(Protocol):
    """Strategy interface selecting Read Replica vs Primary Writer routes."""

    def validate_probe_configuration(
        self,
        watermark_probe: ReplicaWatermarkProbePort | None,
    ) -> None: ...

    def select_route(
        self,
        endpoint: ShardEndpointDTO,
        watermark_probe: ReplicaWatermarkProbePort | None,
        fallback_bulkhead: WriterFallbackBulkheadPort,
    ) -> ReadRouteDecisionDTO: ...
