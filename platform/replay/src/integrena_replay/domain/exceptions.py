"""Replay domain exceptions."""

from __future__ import annotations


class ReplayError(Exception):
    """Base exception for replay errors."""


class UnsupportedReplayStageError(ReplayError):
    """Raised when no processor is registered for the requested ReplayStage."""

    def __init__(self, stage: str) -> None:
        super().__init__(f"No replay processor registered for stage: {stage}")
        self.stage = stage


class ReplayIdempotencyConflictError(ReplayError):
    """Raised when an identical idempotency key is re-submitted with differing payload."""
