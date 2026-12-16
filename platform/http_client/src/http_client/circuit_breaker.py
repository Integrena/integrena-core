"""Async-safe per-endpoint circuit breaker preventing cascading stalls during downstream outages."""

from __future__ import annotations

import asyncio
import math
import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum


class CircuitState(StrEnum):
    """Per-endpoint circuit breaker states."""

    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


@dataclass(frozen=True)
class CircuitPermit:
    """Permit returned by ``EndpointCircuitBreaker.acquire_permit()`` tracking probe ownership."""

    allowed: bool
    is_half_open_probe: bool = False
    generation: int = 0


@dataclass(frozen=True)
class CircuitBreakerConfig:
    """Configuration for per-endpoint outbound circuit breaker."""

    failure_threshold: int = 5
    recovery_timeout_seconds: float = 30.0
    half_open_max_probes: int = 1

    def __post_init__(self) -> None:
        if self.failure_threshold <= 0:
            raise ValueError("failure_threshold must be positive")
        if not math.isfinite(self.recovery_timeout_seconds) or self.recovery_timeout_seconds <= 0.0:
            raise ValueError("recovery_timeout_seconds must be finite and > 0")
        if self.half_open_max_probes <= 0:
            raise ValueError("half_open_max_probes must be positive")


class EndpointCircuitBreaker:
    """Async-safe per-endpoint circuit breaker preventing cascading stalls during downstream outages."""

    def __init__(
        self,
        config: CircuitBreakerConfig | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._config = config or CircuitBreakerConfig()
        self._clock = clock
        self._lock = asyncio.Lock()
        self._state = CircuitState.CLOSED
        self._consecutive_failures = 0
        self._opened_at: float | None = None
        self._half_open_in_flight = 0
        self._generation = 0

    @property
    def state(self) -> CircuitState:
        return self._state

    async def acquire_permit(self) -> CircuitPermit:
        async with self._lock:
            if self._state is CircuitState.CLOSED:
                return CircuitPermit(
                    allowed=True, is_half_open_probe=False, generation=self._generation
                )
            if self._state is CircuitState.OPEN:
                elapsed = self._clock() - (self._opened_at if self._opened_at is not None else 0.0)
                if elapsed >= self._config.recovery_timeout_seconds:
                    self._state = CircuitState.HALF_OPEN
                    self._generation += 1
                    self._half_open_in_flight = 1
                    return CircuitPermit(
                        allowed=True, is_half_open_probe=True, generation=self._generation
                    )
                return CircuitPermit(allowed=False, generation=self._generation)
            if self._half_open_in_flight < self._config.half_open_max_probes:
                self._half_open_in_flight += 1
                return CircuitPermit(
                    allowed=True, is_half_open_probe=True, generation=self._generation
                )
            return CircuitPermit(allowed=False, generation=self._generation)

    async def release_probe(self, permit: CircuitPermit | None = None) -> None:
        """Release an in-flight HALF_OPEN probe permit upon task cancellation (prevents deadlock)."""
        async with self._lock:
            if permit is not None and (
                not permit.is_half_open_probe or permit.generation != self._generation
            ):
                return
            if self._state is CircuitState.HALF_OPEN and self._half_open_in_flight > 0:
                self._half_open_in_flight -= 1

    async def record_success(self, permit: CircuitPermit | None = None) -> None:
        async with self._lock:
            if permit is not None and permit.generation != self._generation:
                return
            if self._state is not CircuitState.CLOSED:
                self._generation += 1
            self._consecutive_failures = 0
            self._opened_at = None
            self._half_open_in_flight = 0
            self._state = CircuitState.CLOSED

    async def record_failure(self, permit: CircuitPermit | None = None) -> None:
        async with self._lock:
            if permit is not None and permit.generation != self._generation:
                return
            if self._state is CircuitState.OPEN:
                # Never push out _opened_at due to late failures from requests started pre-OPEN.
                return
            if self._state is CircuitState.HALF_OPEN:
                self._state = CircuitState.OPEN
                self._generation += 1
                self._opened_at = self._clock()
                self._half_open_in_flight = 0
                return
            self._consecutive_failures += 1
            if self._consecutive_failures >= self._config.failure_threshold:
                self._state = CircuitState.OPEN
                self._generation += 1
                self._opened_at = self._clock()
                self._half_open_in_flight = 0


__all__ = [
    "CircuitBreakerConfig",
    "CircuitPermit",
    "CircuitState",
    "EndpointCircuitBreaker",
]
