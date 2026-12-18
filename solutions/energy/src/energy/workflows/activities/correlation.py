"""3-Tier async Bronze drop correlation resolver (MDM extract slice vs scheduled drop)."""

from __future__ import annotations

from datetime import UTC, datetime

from energy.entities.models import (
    ExtractionJob,
    ExtractionJobRepositoryPort,
    ExtractionJobStatus,
    ExtractionSlice,
    ExtractionSliceStatus,
)
from energy.workflows.contracts import (
    BatchCorrelationResolution,
    CorrelationTier,
)

_OPEN_SLICE_STATUSES: frozenset[ExtractionSliceStatus] = frozenset(
    {ExtractionSliceStatus.PENDING, ExtractionSliceStatus.DISPATCHED}
)


def _slice_overlaps_window(
    slc: ExtractionSlice,
    *,
    start_norm: datetime,
    end_norm: datetime,
) -> bool:
    """Half-open overlap for non-zero intervals so contiguous [D0,D1]/[D1,D2] slices never collide."""
    slc_start = slc.slice_start_utc.astimezone(UTC)
    slc_end = slc.slice_end_utc.astimezone(UTC)
    if start_norm < end_norm and slc_start < slc_end:
        return slc_start < end_norm and slc_end > start_norm
    return slc_start <= end_norm and slc_end >= start_norm


def _disambiguate_exact_boundary(
    candidates: list[ExtractionSlice],
    *,
    start_norm: datetime,
    end_norm: datetime,
) -> list[ExtractionSlice]:
    if len(candidates) <= 1:
        return candidates
    exact = [
        slc
        for slc in candidates
        if slc.slice_start_utc.astimezone(UTC) == start_norm
        and slc.slice_end_utc.astimezone(UTC) == end_norm
    ]
    return exact if len(exact) == 1 else candidates


async def resolve_inbound_batch_correlation(
    *,
    extraction_job_repo: ExtractionJobRepositoryPort,
    hes_vendor: str,
    hes_endpoint_key: str,
    window_start_utc: datetime,
    window_end_utc: datetime,
    explicit_correlation_id: str | None = None,
) -> BatchCorrelationResolution:
    """Resolve an inbound async HES Bronze drop without silent misrouting on ambiguous windows.

    Tier 1: Explicit ``correlation_id`` -> match active RUNNING job via ``list_slices_by_job_id``
            using half-open overlap + exact-boundary disambiguation.
    Tier 2: Missing correlation ID -> query open slices on RUNNING jobs overlapping the window;
            return ``AMBIGUOUS_SLICE_MATCH`` if >1 active slice overlaps (never guess slice[0]!).
    Tier 3: No open slice -> ``UNSOLICITED_SCHEDULED_DROP`` (deliver directly to MDM).
    """
    normalized_vendor = hes_vendor.strip().lower()
    normalized_endpoint = hes_endpoint_key.strip()
    if not normalized_vendor:
        raise ValueError("hes_vendor must be non-empty")
    if not normalized_endpoint:
        raise ValueError("hes_endpoint_key must be non-empty")

    for name, ts in (("window_start_utc", window_start_utc), ("window_end_utc", window_end_utc)):
        if ts.tzinfo is None or ts.utcoffset() is None:
            raise ValueError(f"{name} must be timezone-aware UTC")
    start_norm = window_start_utc.astimezone(UTC)
    end_norm = window_end_utc.astimezone(UTC)
    if end_norm < start_norm:
        raise ValueError("window_end_utc must be >= window_start_utc")

    if explicit_correlation_id is not None and explicit_correlation_id.strip():
        clean_corr = explicit_correlation_id.strip()
        job = await extraction_job_repo.get_job_by_correlation_id(clean_corr)
        if job is None or job.status is not ExtractionJobStatus.RUNNING:
            return BatchCorrelationResolution(
                tier=CorrelationTier.ORPHANED_CORRELATION,
                job_id=job.id if job is not None else None,
            )
        job_slices = await extraction_job_repo.list_slices_by_job_id(job.id)
        matching_slices = [
            slc
            for slc in job_slices
            if slc.hes_vendor.strip().lower() == normalized_vendor
            and slc.hes_endpoint_key.strip() == normalized_endpoint
            and slc.status in _OPEN_SLICE_STATUSES
            and _slice_overlaps_window(slc, start_norm=start_norm, end_norm=end_norm)
        ]
        matching_slices = _disambiguate_exact_boundary(
            matching_slices, start_norm=start_norm, end_norm=end_norm
        )
        if not matching_slices:
            return BatchCorrelationResolution(
                tier=CorrelationTier.ORPHANED_CORRELATION,
                job_id=job.id,
            )
        if len(matching_slices) > 1:
            return BatchCorrelationResolution(
                tier=CorrelationTier.AMBIGUOUS_SLICE_MATCH,
                job_id=job.id,
                candidate_slice_ids=tuple(slc.id for slc in matching_slices),
            )
        return BatchCorrelationResolution(
            tier=CorrelationTier.EXPLICIT_CORRELATION_ID,
            slice_id=matching_slices[0].id,
            job_id=job.id,
            child_workflow_id=f"{job.correlation_id}:hes:{normalized_vendor}",
        )

    window_slices = await extraction_job_repo.find_open_slices_for_window(
        hes_vendor=normalized_vendor,
        hes_endpoint_key=normalized_endpoint,
        window_start_utc=start_norm,
        window_end_utc=end_norm,
    )
    active_matches: list[tuple[ExtractionSlice, ExtractionJob]] = []
    job_cache: dict[str, ExtractionJob | None] = {}
    for slc in window_slices:
        if not _slice_overlaps_window(slc, start_norm=start_norm, end_norm=end_norm):
            continue
        if slc.job_id not in job_cache:
            job_cache[slc.job_id] = await extraction_job_repo.get_job_by_id(slc.job_id)
        parent = job_cache[slc.job_id]
        if parent is not None and parent.status is ExtractionJobStatus.RUNNING:
            active_matches.append((slc, parent))

    if not active_matches:
        return BatchCorrelationResolution(tier=CorrelationTier.UNSOLICITED_SCHEDULED_DROP)

    if len(active_matches) > 1:
        exact = [
            pair
            for pair in active_matches
            if pair[0].slice_start_utc.astimezone(UTC) == start_norm
            and pair[0].slice_end_utc.astimezone(UTC) == end_norm
        ]
        if len(exact) == 1:
            active_matches = exact
        else:
            return BatchCorrelationResolution(
                tier=CorrelationTier.AMBIGUOUS_SLICE_MATCH,
                candidate_slice_ids=tuple(slc.id for slc, _ in active_matches),
            )

    chosen_slice, parent_job = active_matches[0]
    return BatchCorrelationResolution(
        tier=CorrelationTier.OPEN_SLICE_WINDOW_MATCH,
        slice_id=chosen_slice.id,
        job_id=chosen_slice.job_id,
        child_workflow_id=f"{parent_job.correlation_id}:hes:{normalized_vendor}",
    )
