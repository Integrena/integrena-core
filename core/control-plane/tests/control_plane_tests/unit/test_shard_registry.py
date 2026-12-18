"""Unit tests for Data Plane shard registration and virtual bucket ring assignment."""

from __future__ import annotations

import pytest

from control_plane.application import (
    AssignVirtualBucketsCommand,
    AssignVirtualBucketsUseCase,
    BucketSliceInput,
    RegisterDatabaseShardCommand,
    RegisterDatabaseShardUseCase,
)
from control_plane.domain import ShardPlacementStrategy, ShardState
from control_plane.testing import InMemoryShardPlacementAdapter


@pytest.mark.unit
async def test_register_shard_validates_id_dsn_scheme() -> None:
    placement = InMemoryShardPlacementAdapter()
    reg_uc = RegisterDatabaseShardUseCase(shard_placement=placement)

    empty_id = await reg_uc.execute(
        RegisterDatabaseShardCommand(
            shard_id=" ",
            shard_name="Bad",
            writer_dsn="postgresql+asyncpg://u:p@h/d",
            reader_dsn="postgresql+asyncpg://u:p@h/d",
        )
    )
    assert empty_id.is_err
    assert empty_id.unwrap_err().code == "INVALID_SHARD_SPEC"

    bad_scheme = await reg_uc.execute(
        RegisterDatabaseShardCommand(
            shard_id="shard-bad",
            shard_name="Bad",
            writer_dsn="http://u:p@h/d",
            reader_dsn="postgresql+asyncpg://u:p@h/d",
        )
    )
    assert bad_scheme.is_err
    assert bad_scheme.unwrap_err().code == "INVALID_SHARD_DSN"


@pytest.mark.unit
async def test_assign_virtual_buckets_validates_contiguous_ring() -> None:
    placement = InMemoryShardPlacementAdapter()
    reg_uc = RegisterDatabaseShardUseCase(shard_placement=placement)
    assign_uc = AssignVirtualBucketsUseCase(shard_placement=placement)

    for sid in ("shard-1", "shard-2"):
        res = await reg_uc.execute(
            RegisterDatabaseShardCommand(
                shard_id=sid,
                shard_name=f"Pool {sid}",
                writer_dsn=f"postgresql+asyncpg://u:p@h/{sid}",
                reader_dsn=f"postgresql+asyncpg://u:p@h/{sid}",
                routing_strategy=ShardPlacementStrategy.VIRTUAL_BUCKET,
            )
        )
        assert res.is_ok
        assert res.unwrap().status is ShardState.ACTIVE

    gap = await assign_uc.execute(
        AssignVirtualBucketsCommand(
            app_slug="sample_saas",
            slices=(
                BucketSliceInput(bucket_start=0, bucket_end=1999, shard_id="shard-1"),
                BucketSliceInput(bucket_start=2001, bucket_end=4095, shard_id="shard-2"),
            ),
        )
    )
    assert gap.is_err
    assert gap.unwrap_err().code == "DISJOINT_BUCKET_RING"

    missing_shard = await assign_uc.execute(
        AssignVirtualBucketsCommand(
            app_slug="sample_saas",
            slices=(BucketSliceInput(bucket_start=0, bucket_end=4095, shard_id="unknown"),),
        )
    )
    assert missing_shard.is_err
    assert missing_shard.unwrap_err().code == "SHARD_NOT_FOUND"

    ok = await assign_uc.execute(
        AssignVirtualBucketsCommand(
            app_slug="sample_saas",
            slices=(
                BucketSliceInput(bucket_start=0, bucket_end=2047, shard_id="shard-1"),
                BucketSliceInput(bucket_start=2048, bucket_end=4095, shard_id="shard-2"),
            ),
        )
    )
    assert ok.is_ok
    assert len(placement.buckets["sample_saas"]) == 2
