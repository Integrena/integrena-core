"""Opt-in async emitter supervisor with per-component isolated tasks & dynamic events_per_minute cadence."""

from __future__ import annotations

import asyncio
import contextlib
import time
from datetime import UTC, datetime

import structlog

from simulators.common.operating_mode import LoadProfile
from simulators.control.registry import ComponentSimulatorRegistry, RegisteredComponent

logger = structlog.get_logger(__name__)


def compute_tick_interval_seconds(
    events_per_minute: int,
    *,
    min_interval_seconds: float = 0.1,
    idle_poll_seconds: float = 1.0,
) -> float:
    """Compute exact per-component sleep interval derived from events_per_minute."""
    if events_per_minute <= 0:
        return idle_poll_seconds
    return max(min_interval_seconds, 60.0 / float(events_per_minute))


class SimulatorEmitterSupervisor:
    """Manages isolated per-component async tick loops honoring live events_per_minute cadences."""

    def __init__(
        self,
        registry: ComponentSimulatorRegistry,
        *,
        min_tick_interval_seconds: float = 0.1,
        idle_poll_seconds: float = 1.0,
        max_sleep_quantum_seconds: float = 1.0,
    ) -> None:
        if min_tick_interval_seconds <= 0.0:
            raise ValueError("min_tick_interval_seconds must be > 0")
        if idle_poll_seconds <= 0.0:
            raise ValueError("idle_poll_seconds must be > 0")
        if max_sleep_quantum_seconds <= 0.0:
            raise ValueError("max_sleep_quantum_seconds must be > 0")
        self._registry = registry
        self._min_tick_interval = min_tick_interval_seconds
        self._idle_poll_seconds = idle_poll_seconds
        self._max_sleep_quantum = max_sleep_quantum_seconds
        self._stop_event = asyncio.Event()
        self._tasks: dict[str, asyncio.Task[None]] = {}

    @property
    def is_running(self) -> bool:
        return any(not task.done() for task in self._tasks.values())

    async def start(self) -> None:
        if self.is_running:
            return
        self._stop_event.clear()
        self._tasks = {
            entry.component.component_id: asyncio.create_task(
                self._component_loop(entry),
                name=f"sim-emitter-{entry.component.component_id}",
            )
            for entry in self._registry.entries()
        }
        logger.info(
            "simulator_emitter_supervisor_started",
            component_count=len(self._tasks),
            min_tick_interval_seconds=self._min_tick_interval,
        )

    async def stop(self) -> None:
        self._stop_event.set()
        tasks = list(self._tasks.values())
        self._tasks.clear()
        for task in tasks:
            task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        logger.info("simulator_emitter_supervisor_stopped")

    async def _tick_single_entry(
        self,
        entry: RegisteredComponent,
        *,
        now_utc: datetime,
    ) -> int:
        snap = entry.component.get_status()
        if snap.load_profile is LoadProfile.PAUSED or snap.events_per_minute <= 0:
            return 0
        try:
            res = await entry.component.emit_tick(now_utc=now_utc)
        except asyncio.CancelledError:
            raise
        except Exception:  # Component task isolation prevents one broken simulator killing siblings
            logger.exception(
                "simulator_component_tick_crashed",
                component_id=snap.component_id,
            )
            return 0
        if res.is_err:
            err = res.unwrap_err()
            logger.error(
                "simulator_component_tick_failed",
                component_id=snap.component_id,
                error_code=err.code,
            )
            return 0
        tick = res.unwrap()
        if tick.errors:
            logger.error(
                "simulator_component_tick_reported_errors",
                component_id=snap.component_id,
                error_count=len(tick.errors),
            )
        return tick.emitted_count

    async def tick_once(self, *, now_utc: datetime | None = None) -> int:
        """Execute one concurrent supervisor sweep across all active non-PAUSED components."""
        ts = (now_utc or datetime.now(UTC)).astimezone(UTC)
        entries = self._registry.entries()
        if not entries:
            return 0
        results = await asyncio.gather(
            *(self._tick_single_entry(entry, now_utc=ts) for entry in entries)
        )
        return sum(results)

    async def _component_loop(self, entry: RegisteredComponent) -> None:
        while not self._stop_event.is_set():
            snap = entry.component.get_status()
            if snap.load_profile is LoadProfile.PAUSED or snap.events_per_minute <= 0:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(
                        self._stop_event.wait(),
                        timeout=min(self._idle_poll_seconds, self._max_sleep_quantum),
                    )
                continue

            await self._tick_single_entry(entry, now_utc=datetime.now(UTC))
            tick_finished_at = time.monotonic()

            while not self._stop_event.is_set():
                latest = entry.component.get_status()
                if latest.load_profile is LoadProfile.PAUSED or latest.events_per_minute <= 0:
                    break
                target_delay = compute_tick_interval_seconds(
                    latest.events_per_minute,
                    min_interval_seconds=self._min_tick_interval,
                    idle_poll_seconds=self._idle_poll_seconds,
                )
                remaining = target_delay - (time.monotonic() - tick_finished_at)
                if remaining <= 0.0:
                    break
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(
                        self._stop_event.wait(),
                        timeout=min(remaining, self._max_sleep_quantum),
                    )
