"""Shared deterministic Temporal helper for validated Signal-driven GEM parent crosswalk waiting."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import timedelta

from temporalio import workflow

from energy.entities.models import GemEntityType
from energy.workflows.contracts import (
    ParentLinkCheckRequestDto,
    ParentLinkCheckResultDto,
    ParentLinkedSignal,
)
from temporal.contracts import WorkflowTaskQueue
from temporal.errors import build_activity_retry_policy

ACTIVITY_CHECK_PARENT_GEM = "energy.check_parent_gem_link"
_MAX_BUFFERED_PARENT_SIGNALS = 64


def _signal_dedup_key(signal: ParentLinkedSignal) -> tuple[str, str, str]:
    return (
        signal.parent_entity_type.strip().upper(),
        signal.parent_canonical_id.strip(),
        signal.target_system.strip().lower(),
    )


def buffer_parent_linked_signal(
    buffer: list[ParentLinkedSignal], signal: ParentLinkedSignal
) -> None:
    """Append an inbound ParentLinkedSignal with dedup and bounded FIFO eviction."""
    if not signal.external_parent_id.strip():
        return
    key = _signal_dedup_key(signal)
    for idx, existing in enumerate(buffer):
        if _signal_dedup_key(existing) == key:
            buffer.pop(idx)
            break
    if len(buffer) >= _MAX_BUFFERED_PARENT_SIGNALS:
        buffer.pop(0)
    buffer.append(signal)


def find_matching_parent_signal(
    buffer: Sequence[ParentLinkedSignal],
    *,
    required_service_point_id: str,
    target_system: str,
) -> str | None:
    """Return external_parent_id ONLY when entity_type, canonical_id, and target_system all match."""
    want_sp = required_service_point_id.strip()
    want_sys = target_system.strip().lower()
    for sig in buffer:
        if (
            sig.parent_entity_type.strip().upper() == GemEntityType.SERVICE_POINT.value
            and sig.parent_canonical_id.strip() == want_sp
            and sig.target_system.strip().lower() == want_sys
            and sig.external_parent_id.strip()
        ):
            return sig.external_parent_id.strip()
    return None


async def await_parent_service_point_link(
    *,
    required_service_point_id: str | None,
    target_system: str,
    timeout_seconds: int,
    signal_buffer: Sequence[ParentLinkedSignal],
) -> tuple[bool, str | None]:
    """Ensure a parent ServicePoint is linked in GEM before outbound ERP sync.

    1. Checks already-buffered matching signals first (avoids wasted DB activity on SignalWithStart).
    2. Queries GEM via ``energy.check_parent_gem_link``.
    3. Parks durably on ``workflow.wait_condition`` matching strictly on entity_type, canonical_id,
       and target_system.
    """
    if not required_service_point_id or not required_service_point_id.strip():
        return (True, None)

    clean_sp = required_service_point_id.strip()
    clean_sys = target_system.strip().lower()

    early_match = find_matching_parent_signal(
        signal_buffer,
        required_service_point_id=clean_sp,
        target_system=clean_sys,
    )
    if early_match is not None:
        return (True, early_match)

    check_res: ParentLinkCheckResultDto = await workflow.execute_activity(
        ACTIVITY_CHECK_PARENT_GEM,
        ParentLinkCheckRequestDto(
            parent_entity_type=GemEntityType.SERVICE_POINT.value,
            parent_canonical_id=clean_sp,
            target_system=clean_sys,
        ),
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        start_to_close_timeout=timedelta(seconds=30),
        retry_policy=build_activity_retry_policy(maximum_attempts=3),
        result_type=ParentLinkCheckResultDto,
    )
    if check_res.is_linked and check_res.external_parent_id:
        return (True, check_res.external_parent_id)

    try:
        await workflow.wait_condition(
            lambda: (
                find_matching_parent_signal(
                    signal_buffer,
                    required_service_point_id=clean_sp,
                    target_system=clean_sys,
                )
                is not None
            ),
            timeout=timedelta(seconds=max(1, timeout_seconds)),
        )
    except TimeoutError:
        return (False, None)
    return (
        True,
        find_matching_parent_signal(
            signal_buffer,
            required_service_point_id=clean_sp,
            target_system=clean_sys,
        ),
    )
