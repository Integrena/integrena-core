"""Unit tests for deterministic blake2b VirtualBucketRing cellular placement."""

from __future__ import annotations

import pytest

from sharding.domain.cellular_ring import VirtualBucketRing, compute_virtual_bucket
from sharding.domain.constants import (
    VIRTUAL_BUCKET_RING_SIZE,
    DatabaseShardStatus,
    ShardResolutionStatus,
    ShardRoutingStrategy,
)
from sharding.domain.topology import ShardEndpointDTO, VirtualBucketAssignmentDTO


def _sample_shards() -> dict[str, ShardEndpointDTO]:
    return {
        "shard-a": ShardEndpointDTO(
            shard_id="shard-a",
            shard_name="Shard A",
            writer_dsn="postgresql+asyncpg://u:p@localhost:5432/sa",
            reader_dsn="postgresql+asyncpg://u:p@localhost:5432/sa",
            status=DatabaseShardStatus.ACTIVE,
            routing_strategy=ShardRoutingStrategy.VIRTUAL_BUCKET_RING,
        ),
        "shard-b": ShardEndpointDTO(
            shard_id="shard-b",
            shard_name="Shard B",
            writer_dsn="postgresql+asyncpg://u:p@localhost:5432/sb",
            reader_dsn="postgresql+asyncpg://u:p@localhost:5432/sb",
            status=DatabaseShardStatus.WRITE_FENCED,
            routing_strategy=ShardRoutingStrategy.VIRTUAL_BUCKET_RING,
        ),
    }


def _sample_assignments() -> list[VirtualBucketAssignmentDTO]:
    half = VIRTUAL_BUCKET_RING_SIZE // 2
    return [
        VirtualBucketAssignmentDTO(
            assignment_id="vba-1",
            app_slug="platform",
            bucket_start=0,
            bucket_end=half - 1,
            shard_id="shard-a",
        ),
        VirtualBucketAssignmentDTO(
            assignment_id="vba-2",
            app_slug="platform",
            bucket_start=half,
            bucket_end=VIRTUAL_BUCKET_RING_SIZE - 1,
            shard_id="shard-b",
        ),
    ]


@pytest.mark.unit
def test_compute_virtual_bucket_hashes_deterministically() -> None:
    bucket_one = compute_virtual_bucket("t-1:subject-alpha")
    bucket_two = compute_virtual_bucket("t-1:subject-alpha")
    assert bucket_one == bucket_two
    assert 0 <= bucket_one < VIRTUAL_BUCKET_RING_SIZE


@pytest.mark.unit
def test_virtual_bucket_ring_rejects_partial_coverage() -> None:
    with pytest.raises(ValueError, match="cover"):
        VirtualBucketRing.from_assignments(
            assignments=[_sample_assignments()[0]],
            shards_by_id=_sample_shards(),
        )


@pytest.mark.unit
def test_virtual_bucket_ring_blocks_writes_to_write_fenced_shard() -> None:
    ring = VirtualBucketRing.from_assignments(
        assignments=_sample_assignments(),
        shards_by_id=_sample_shards(),
    )
    half = VIRTUAL_BUCKET_RING_SIZE // 2
    fenced_subject = next(
        f"sub-{idx}" for idx in range(500) if compute_virtual_bucket(f"sub-{idx}") >= half
    )
    read_outcome = ring.resolve_subject(fenced_subject)
    assert read_outcome.status is ShardResolutionStatus.RESOLVED
    assert read_outcome.endpoint is not None
    assert read_outcome.endpoint.shard_id == "shard-b"

    write_outcome = ring.resolve_subject_for_write(fenced_subject)
    assert write_outcome.status is ShardResolutionStatus.WRITE_FENCED
