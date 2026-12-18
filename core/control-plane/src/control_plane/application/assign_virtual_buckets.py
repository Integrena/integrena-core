"""Use Case for assigning contiguous virtual bucket ranges to pooled shards."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from control_plane.domain import VIRTUAL_BUCKET_RING_MAX, BucketRangeSpec
from control_plane.ports import ShardPlacementPort
from seedwork import DomainError, NotFoundError, Result, ValidationError


@dataclass(frozen=True)
class BucketSliceInput:
    """Single contiguous `[bucket_start, bucket_end] -> shard_id` assignment slice."""

    bucket_start: int
    bucket_end: int
    shard_id: str


@dataclass(frozen=True)
class AssignVirtualBucketsCommand:
    """Co-located CQRS command replacing full `[0..4095]` ring assignments for an app."""

    app_slug: str
    slices: Sequence[BucketSliceInput]


class AssignVirtualBucketsUseCase:
    """Validates contiguous gap-free virtual bucket coverage before atomic assignment."""

    def __init__(self, *, shard_placement: ShardPlacementPort) -> None:
        self._placement = shard_placement

    async def execute(
        self, command: AssignVirtualBucketsCommand
    ) -> Result[tuple[BucketRangeSpec, ...], DomainError]:
        clean_app = command.app_slug.strip().lower()
        if not clean_app:
            return Result.fail(
                ValidationError(code="INVALID_APP_SLUG", message="app_slug must be non-empty.")
            )
        if not command.slices:
            return Result.fail(
                ValidationError(
                    code="EMPTY_BUCKET_RING",
                    message="Virtual bucket slices must cover [0, 4095] without gaps.",
                )
            )

        ordered = sorted(command.slices, key=lambda s: (s.bucket_start, s.bucket_end))
        if ordered[0].bucket_start != 0 or ordered[-1].bucket_end != VIRTUAL_BUCKET_RING_MAX:
            return Result.fail(
                ValidationError(
                    code="INCOMPLETE_BUCKET_RING",
                    message=f"Bucket ring must start at 0 and end at {VIRTUAL_BUCKET_RING_MAX}.",
                )
            )

        checked_shards: set[str] = set()
        for idx, sl in enumerate(ordered):
            if sl.bucket_start > sl.bucket_end:
                return Result.fail(
                    ValidationError(
                        code="INVALID_BUCKET_RANGE",
                        message="bucket_start cannot exceed bucket_end.",
                    )
                )
            if idx > 0 and sl.bucket_start != ordered[idx - 1].bucket_end + 1:
                return Result.fail(
                    ValidationError(
                        code="DISJOINT_BUCKET_RING",
                        message="Bucket ranges must be contiguous without gaps or overlaps.",
                    )
                )
            clean_sid = sl.shard_id.strip()
            if not clean_sid:
                return Result.fail(
                    ValidationError(code="INVALID_SHARD_SPEC", message="shard_id cannot be empty.")
                )
            if clean_sid not in checked_shards:
                if await self._placement.get_shard(clean_sid) is None:
                    return Result.fail(
                        NotFoundError(
                            code="SHARD_NOT_FOUND",
                            message=f"Shard '{clean_sid}' is not registered.",
                        )
                    )
                checked_shards.add(clean_sid)

        specs = tuple(
            BucketRangeSpec(
                assignment_id=f"{clean_app}:{sl.bucket_start}:{sl.bucket_end}",
                app_slug=clean_app,
                bucket_start=sl.bucket_start,
                bucket_end=sl.bucket_end,
                shard_id=sl.shard_id.strip(),
            )
            for sl in ordered
        )
        return await self._placement.assign_virtual_buckets(app_slug=clean_app, ranges=specs)


__all__ = [
    "AssignVirtualBucketsCommand",
    "AssignVirtualBucketsUseCase",
    "BucketSliceInput",
]
