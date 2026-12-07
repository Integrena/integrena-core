"""MetricsPort — Abstract interface for application metrics."""

from __future__ import annotations

from abc import ABC, abstractmethod


class MetricsPort(ABC):
    """Port for recording counter and histogram metrics."""

    @abstractmethod
    def increment(
        self, name: str, value: float = 1.0, labels: dict[str, str] | None = None
    ) -> None: ...

    @abstractmethod
    def observe(self, name: str, value: float, labels: dict[str, str] | None = None) -> None: ...
