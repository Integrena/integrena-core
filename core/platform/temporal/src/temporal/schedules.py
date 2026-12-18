"""Domain-agnostic Temporal Schedule management (upsert, delete, immediate trigger)."""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Protocol

import structlog
from temporalio.client import (
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleIntervalSpec,
    ScheduleOverlapPolicy,
    SchedulePolicy,
    ScheduleSpec,
    ScheduleUpdate,
    ScheduleUpdateInput,
)
from temporalio.service import RPCError, RPCStatusCode

from seedwork import DomainError, NotFoundError, Result, TransientError, ValidationError


class ScheduleHandlePort(Protocol):
    """Minimal protocol satisfied by Temporal's ScheduleHandle."""

    async def update(
        self,
        updater: Callable[[ScheduleUpdateInput], Awaitable[ScheduleUpdate | None]],
    ) -> None: ...

    async def delete(self) -> None: ...

    async def trigger(self, *, overlap: ScheduleOverlapPolicy | None = None) -> None: ...


class ScheduleClientPort(Protocol):
    """Minimal protocol satisfied by ``temporalio.client.Client`` for schedule operations."""

    async def create_schedule(self, id: str, schedule: Schedule) -> ScheduleHandlePort: ...

    def get_schedule_handle(self, id: str) -> ScheduleHandlePort: ...


logger = structlog.get_logger(__name__)

_SIMPLE_INTERVAL_RE = re.compile(r"^([1-9][0-9]*)([smhd])$")
_CRON_FIELDS_COUNT = 5
_CRON_FIELD_RE = re.compile(r"^(\*|\d+(-\d+)?)(/\d+)?(,(\*|\d+(-\d+)?)(/\d+)?)*$")
_CRON_BOUNDS: tuple[tuple[int, int], ...] = (
    (0, 59),  # minute
    (0, 23),  # hour
    (1, 31),  # day of month
    (1, 12),  # month
    (0, 7),  # day of week (0 or 7 = Sunday)
)


def _is_valid_cron_field(token: str, min_val: int, max_val: int) -> bool:
    if _CRON_FIELD_RE.match(token) is None:
        return False
    for part in token.split(","):
        base, *step_parts = part.split("/")
        if step_parts and int(step_parts[0]) <= 0:
            return False
        if base == "*":
            continue
        nums = [int(n) for n in base.split("-")]
        if any(n < min_val or n > max_val for n in nums):
            return False
        if len(nums) == 2 and nums[0] > nums[1]:
            return False
    return True


@dataclass(frozen=True)
class ParsedScheduleCadence:
    """Validated cadence parsed from either a human interval ('15m', '1h') or 5-field cron."""

    raw: str
    interval: timedelta | None = None
    cron_expression: str | None = None


def parse_schedule_interval(spec: str) -> Result[ParsedScheduleCadence, DomainError]:
    """Parse a cadence string such as ``'5m'``, ``'1h'``, ``'24h'``, or a 5-field cron expression."""
    cleaned = spec.strip()
    if not cleaned:
        return Result.fail(
            ValidationError(
                code="INVALID_SCHEDULE_INTERVAL",
                message="Schedule interval must be non-empty.",
                remediation_hint="Use an interval like '5m', '15m', '1h', '6h', '24h', or a 5-field cron.",
            )
        )
    match = _SIMPLE_INTERVAL_RE.match(cleaned.lower())
    if match is not None:
        amount = int(match.group(1))
        unit = match.group(2)
        if unit == "s":
            delta = timedelta(seconds=amount)
        elif unit == "m":
            delta = timedelta(minutes=amount)
        elif unit == "h":
            delta = timedelta(hours=amount)
        else:
            delta = timedelta(days=amount)
        if delta < timedelta(minutes=1):
            return Result.fail(
                ValidationError(
                    code="SCHEDULE_INTERVAL_TOO_SHORT",
                    message=f"Schedule interval '{spec}' is shorter than the 1-minute minimum.",
                    remediation_hint="Use an interval of at least '1m' (recommended: '5m', '15m', or '1h').",
                )
            )
        return Result.ok(ParsedScheduleCadence(raw=cleaned, interval=delta))

    parts = cleaned.split()
    if len(parts) == _CRON_FIELDS_COUNT and all(
        _is_valid_cron_field(token, lo, hi)
        for token, (lo, hi) in zip(parts, _CRON_BOUNDS, strict=True)
    ):
        return Result.ok(ParsedScheduleCadence(raw=cleaned, cron_expression=cleaned))

    return Result.fail(
        ValidationError(
            code="INVALID_SCHEDULE_INTERVAL",
            message=f"Unsupported schedule interval '{spec}'.",
            remediation_hint="Use '5m', '15m', '1h', '6h', '24h', or a 5-field cron expression.",
        )
    )


def _build_schedule_spec(cadence: ParsedScheduleCadence) -> ScheduleSpec:
    if cadence.interval is not None:
        return ScheduleSpec(intervals=[ScheduleIntervalSpec(every=cadence.interval)])
    cron = cadence.cron_expression or "0 * * * *"
    return ScheduleSpec(cron_expressions=[cron])


class TemporalScheduleManager:
    """Idempotent wrapper around Temporal's native Schedules API."""

    async def upsert_schedule(
        self,
        client: ScheduleClientPort,
        *,
        schedule_id: str,
        workflow_name: str,
        workflow_id_prefix: str,
        workflow_arg: object,
        task_queue: str,
        schedule_interval: str,
    ) -> Result[str, DomainError]:
        """Create or update a Temporal Schedule with SKIP overlap policy."""
        cadence_res = parse_schedule_interval(schedule_interval)
        if cadence_res.is_err:
            return Result.fail(cadence_res.unwrap_err())

        schedule_spec = _build_schedule_spec(cadence_res.unwrap())
        action = ScheduleActionStartWorkflow(
            workflow_name,
            workflow_arg,
            id=workflow_id_prefix,
            task_queue=task_queue,
        )
        policy = SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP)
        desired = Schedule(action=action, spec=schedule_spec, policy=policy)

        try:
            await client.create_schedule(schedule_id, desired)
            logger.info(
                "temporal_schedule_created",
                schedule_id=schedule_id,
                workflow_name=workflow_name,
                task_queue=task_queue,
                schedule_interval=schedule_interval,
            )
            return Result.ok(schedule_id)
        except RPCError as exc:
            if exc.status != RPCStatusCode.ALREADY_EXISTS:
                logger.exception(
                    "temporal_schedule_create_failed",
                    schedule_id=schedule_id,
                    workflow_name=workflow_name,
                )
                return Result.fail(
                    TransientError(
                        code="TEMPORAL_SCHEDULE_CREATE_FAILED",
                        message=f"Failed to create Temporal Schedule '{schedule_id}': {exc}",
                        remediation_hint="Verify Temporal server connectivity and retry.",
                    )
                )

        handle = client.get_schedule_handle(schedule_id)

        async def _updater(_inp: ScheduleUpdateInput) -> ScheduleUpdate:
            return ScheduleUpdate(schedule=desired)

        try:
            await handle.update(_updater)
            logger.info(
                "temporal_schedule_updated",
                schedule_id=schedule_id,
                workflow_name=workflow_name,
                task_queue=task_queue,
                schedule_interval=schedule_interval,
            )
            return Result.ok(schedule_id)
        except RPCError as exc:
            logger.exception(
                "temporal_schedule_update_failed",
                schedule_id=schedule_id,
                workflow_name=workflow_name,
            )
            return Result.fail(
                TransientError(
                    code="TEMPORAL_SCHEDULE_UPDATE_FAILED",
                    message=f"Failed to update Temporal Schedule '{schedule_id}': {exc}",
                    remediation_hint="Verify Temporal server connectivity and retry.",
                )
            )

    async def delete_schedule(
        self,
        client: ScheduleClientPort,
        *,
        schedule_id: str,
    ) -> Result[None, DomainError]:
        """Delete a Temporal Schedule if present (idempotent on NOT_FOUND)."""
        handle = client.get_schedule_handle(schedule_id)
        try:
            await handle.delete()
            logger.info("temporal_schedule_deleted", schedule_id=schedule_id)
            return Result.ok(None)
        except RPCError as exc:
            if exc.status == RPCStatusCode.NOT_FOUND:
                return Result.ok(None)
            logger.exception("temporal_schedule_delete_failed", schedule_id=schedule_id)
            return Result.fail(
                TransientError(
                    code="TEMPORAL_SCHEDULE_DELETE_FAILED",
                    message=f"Failed to delete Temporal Schedule '{schedule_id}': {exc}",
                    remediation_hint="Verify Temporal server connectivity and retry.",
                )
            )

    async def trigger_schedule_now(
        self,
        client: ScheduleClientPort,
        *,
        schedule_id: str,
    ) -> Result[None, DomainError]:
        """Trigger an immediate execution of an existing Temporal Schedule."""
        handle = client.get_schedule_handle(schedule_id)
        try:
            await handle.trigger(overlap=ScheduleOverlapPolicy.SKIP)
            logger.info("temporal_schedule_triggered", schedule_id=schedule_id)
            return Result.ok(None)
        except RPCError as exc:
            logger.exception("temporal_schedule_trigger_failed", schedule_id=schedule_id)
            if exc.status == RPCStatusCode.NOT_FOUND:
                return Result.fail(
                    NotFoundError(
                        code="TEMPORAL_SCHEDULE_NOT_FOUND",
                        message=f"Temporal Schedule '{schedule_id}' was not found: {exc}",
                        remediation_hint="Verify the schedule exists before triggering it.",
                    )
                )
            return Result.fail(
                TransientError(
                    code="TEMPORAL_SCHEDULE_TRIGGER_FAILED",
                    message=f"Failed to trigger Temporal Schedule '{schedule_id}': {exc}",
                    remediation_hint="Verify Temporal is reachable and retry.",
                )
            )


__all__ = [
    "ParsedScheduleCadence",
    "TemporalScheduleManager",
    "parse_schedule_interval",
]
