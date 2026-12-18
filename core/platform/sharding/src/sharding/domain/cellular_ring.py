"""Deterministic 4,096-bucket consistent-hash ring for cellular shard routing."""

from __future__ import annotations

import hashlib
from bisect import bisect_right
from collections.abc import Mapping, Sequence

from sharding.domain.constants import (
    VIRTUAL_BUCKET_RING_SIZE,
    DatabaseShardStatus,
    ShardResolutionFailureReason,
    ShardResolutionStatus,
)
from sharding.domain.topology import (
    ShardEndpointDTO,
    ShardResolutionOutcome,
    VirtualBucketAssignmentDTO,
)


def compute_virtual_bucket(
    subject_key: str,
    ring_size: int = VIRTUAL_BUCKET_RING_SIZE,
) -> int:
    """Compute a deterministic blake2b virtual bucket in ``[0, ring_size)``."""
    normalized = subject_key.strip()
    if not normalized:
        raise ValueError("subject_key must be non-empty")
    if ring_size <= 0:
        raise ValueError("ring_size must be strictly positive")
    digest = hashlib.blake2b(normalized.encode("utf-8"), digest_size=8).digest()
    uint64_hash = int.from_bytes(digest, byteorder="big", signed=False)
    return uint64_hash % ring_size


class VirtualBucketRing:
    """Immutable binary-searchable cellular ring covering ``[0, ring_size - 1]``."""

    def __init__(
        self,
        starts: tuple[int, ...],
        ends: tuple[int, ...],
        endpoints: tuple[ShardEndpointDTO, ...],
        ring_size: int = VIRTUAL_BUCKET_RING_SIZE,
    ) -> None:
        self._starts = starts
        self._ends = ends
        self._endpoints = endpoints
        self._ring_size = ring_size

    @classmethod
    def from_assignments(
        cls,
        assignments: Sequence[VirtualBucketAssignmentDTO],
        shards_by_id: Mapping[str, ShardEndpointDTO],
        ring_size: int = VIRTUAL_BUCKET_RING_SIZE,
    ) -> VirtualBucketRing:
        """Validate full contiguous coverage of ``[0..ring_size-1]`` and build the ring."""
        if not assignments:
            raise ValueError(f"VirtualBucketRing must cover 0..{ring_size - 1}, got empty list")

        ordered = sorted(assignments, key=lambda item: item.bucket_start)
        expected_start = 0
        starts: list[int] = []
        ends: list[int] = []
        endpoints: list[ShardEndpointDTO] = []

        for item in ordered:
            if item.bucket_start != expected_start or item.bucket_end < item.bucket_start:
                raise ValueError(
                    f"VirtualBucketRing must cover 0..{ring_size - 1} contiguously "
                    "without gaps or overlaps"
                )
            endpoint = shards_by_id.get(item.shard_id)
            if endpoint is None:
                raise ValueError(f"Missing ShardEndpointDTO for shard_id '{item.shard_id}'")
            starts.append(item.bucket_start)
            ends.append(item.bucket_end)
            endpoints.append(endpoint)
            expected_start = item.bucket_end + 1

        if expected_start != ring_size:
            raise ValueError(
                f"VirtualBucketRing must cover 0..{ring_size - 1}, ended at {expected_start - 1}"
            )

        return cls(
            starts=tuple(starts),
            ends=tuple(ends),
            endpoints=tuple(endpoints),
            ring_size=ring_size,
        )

    def _lookup_endpoint(self, bucket: int) -> ShardEndpointDTO | None:
        if bucket < 0 or bucket >= self._ring_size:
            return None
        idx = bisect_right(self._starts, bucket) - 1
        if idx < 0 or bucket > self._ends[idx]:
            return None
        return self._endpoints[idx]

    def resolve_bucket(self, bucket: int) -> ShardResolutionOutcome:
        """Resolve a virtual bucket for read queries (permits ``WRITE_FENCED`` shards)."""
        endpoint = self._lookup_endpoint(bucket)
        if endpoint is None or endpoint.status == DatabaseShardStatus.INACTIVE:
            return ShardResolutionOutcome(
                status=ShardResolutionStatus.NOT_FOUND,
                endpoint=None,
                virtual_bucket=bucket,
                reason=ShardResolutionFailureReason.BUCKET_UNMAPPED_OR_INACTIVE,
            )
        return ShardResolutionOutcome(
            status=ShardResolutionStatus.RESOLVED,
            endpoint=endpoint,
            virtual_bucket=bucket,
        )

    def resolve_subject(self, subject_key: str) -> ShardResolutionOutcome:
        """Resolve subject endpoint via consistent hash bucket for read queries."""
        bucket = compute_virtual_bucket(subject_key, ring_size=self._ring_size)
        return self.resolve_bucket(bucket)

    def resolve_subject_for_write(self, subject_key: str) -> ShardResolutionOutcome:
        """Resolve target shard for writes (blocks ``WRITE_FENCED`` and ``INACTIVE`` shards)."""
        bucket = compute_virtual_bucket(subject_key, ring_size=self._ring_size)
        outcome = self.resolve_bucket(bucket)
        if outcome.status != ShardResolutionStatus.RESOLVED or outcome.endpoint is None:
            return outcome
        if outcome.endpoint.status == DatabaseShardStatus.WRITE_FENCED:
            return ShardResolutionOutcome(
                status=ShardResolutionStatus.WRITE_FENCED,
                endpoint=outcome.endpoint,
                virtual_bucket=bucket,
                reason=ShardResolutionFailureReason.CUTOVER_WRITE_FENCE,
            )
        return outcome
