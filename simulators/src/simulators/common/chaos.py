"""Deterministic chaos & brownout injection engine for utility simulators."""

from __future__ import annotations

import math
import random
import threading
from dataclasses import dataclass, field
from enum import StrEnum


class FaultMode(StrEnum):
    """Supported deterministic/probabilistic fault outcomes for simulator endpoints."""

    ALLOW = "ALLOW"
    RATE_LIMIT_429 = "RATE_LIMIT_429"
    UNAVAILABLE_503 = "UNAVAILABLE_503"
    VENDOR_ERROR = "VENDOR_ERROR"
    MALFORMED_BODY = "MALFORMED_BODY"


@dataclass(frozen=True)
class ChaosDecision:
    """Evaluated fault decision for one incoming simulator HTTP/SOAP request."""

    mode: FaultMode
    http_status: int = 200
    retry_after_seconds: int | None = None
    reason: str = ""


@dataclass(frozen=True)
class ChaosPolicy:
    """Immutable chaos configuration supporting exact sequences and seeded probabilistic rates.

    ``scripted_sequence`` (if non-empty) overrides probabilistic rates for the first ``N`` calls
    (e.g. ``(FaultMode.RATE_LIMIT_429, FaultMode.ALLOW)`` to prove exact ``Retry-After`` recovery).
    """

    seed: int = 42
    rate_limit_probability: float = 0.0
    unavailable_probability: float = 0.0
    vendor_error_probability: float = 0.0
    malformed_body_probability: float = 0.0
    retry_after_seconds: int = 45
    scripted_sequence: tuple[FaultMode, ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        if isinstance(self.seed, bool):
            raise ValueError("seed must be an integer, not bool")
        probs = (
            self.rate_limit_probability,
            self.unavailable_probability,
            self.vendor_error_probability,
            self.malformed_body_probability,
        )
        for p in probs:
            if isinstance(p, bool) or not math.isfinite(p) or not (0.0 <= p <= 1.0):
                raise ValueError(f"Chaos probability must be finite in [0.0, 1.0], got {p!r}")
        if sum(probs) > 1.0 + 1e-9:
            raise ValueError(f"Sum of chaos probabilities must be <= 1.0, got {sum(probs)}")
        if isinstance(self.retry_after_seconds, bool) or self.retry_after_seconds < 1:
            raise ValueError(
                f"retry_after_seconds must be an int >= 1, got {self.retry_after_seconds!r}"
            )


class ChaosEngine:
    """Thread-safe deterministic chaos injector injected per simulator server instance."""

    def __init__(self, policy: ChaosPolicy | None = None) -> None:
        self._policy = policy or ChaosPolicy()
        self._rng = random.Random(self._policy.seed)
        self._lock = threading.Lock()
        self._call_count = 0
        self._fault_counts: dict[FaultMode, int] = {mode: 0 for mode in FaultMode}

    @property
    def policy(self) -> ChaosPolicy:
        return self._policy

    @property
    def total_calls(self) -> int:
        with self._lock:
            return self._call_count

    def snapshot_counts(self) -> dict[str, int]:
        with self._lock:
            return {mode.value: count for mode, count in self._fault_counts.items()}

    def reset(self, policy: ChaosPolicy | None = None) -> None:
        with self._lock:
            if policy is not None:
                self._policy = policy
            self._rng = random.Random(self._policy.seed)
            self._call_count = 0
            self._fault_counts = {mode: 0 for mode in FaultMode}

    def evaluate(self) -> ChaosDecision:
        """Advance request sequence and return the next deterministic fault decision."""
        with self._lock:
            idx = self._call_count
            self._call_count += 1
            if idx < len(self._policy.scripted_sequence):
                mode = self._policy.scripted_sequence[idx]
            else:
                roll = self._rng.random()
                p_429 = self._policy.rate_limit_probability
                p_503 = p_429 + self._policy.unavailable_probability
                p_err = p_503 + self._policy.vendor_error_probability
                p_mal = p_err + self._policy.malformed_body_probability
                if roll < p_429:
                    mode = FaultMode.RATE_LIMIT_429
                elif roll < p_503:
                    mode = FaultMode.UNAVAILABLE_503
                elif roll < p_err:
                    mode = FaultMode.VENDOR_ERROR
                elif roll < p_mal:
                    mode = FaultMode.MALFORMED_BODY
                else:
                    mode = FaultMode.ALLOW
            self._fault_counts[mode] += 1
            retry_after = self._policy.retry_after_seconds

        if mode is FaultMode.RATE_LIMIT_429:
            return ChaosDecision(
                mode=mode,
                http_status=429,
                retry_after_seconds=retry_after,
                reason="Simulated upstream HTTP 429 rate limit",
            )
        if mode is FaultMode.UNAVAILABLE_503:
            return ChaosDecision(
                mode=mode,
                http_status=503,
                retry_after_seconds=retry_after,
                reason="Simulated upstream HTTP 503 transient brownout",
            )
        if mode is FaultMode.VENDOR_ERROR:
            return ChaosDecision(
                mode=mode,
                http_status=200,
                reason="Simulated vendor-level application fault",
            )
        if mode is FaultMode.MALFORMED_BODY:
            return ChaosDecision(
                mode=mode,
                http_status=200,
                reason="Simulated truncated/corrupted response payload",
            )
        return ChaosDecision(mode=FaultMode.ALLOW, http_status=200)
