"""TracerPort & SpanPort — Abstract interfaces for distributed tracing."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Generator
from contextlib import contextmanager

from opentelemetry.util.types import AttributeValue


class SpanPort(ABC):
    """Represents a single unit of work in a distributed trace."""

    @abstractmethod
    def set_attribute(self, key: str, value: AttributeValue) -> None: ...

    @abstractmethod
    def record_exception(self, exception: Exception) -> None: ...

    @abstractmethod
    def set_status_error(self, description: str) -> None: ...


class TracerPort(ABC):
    """Port for distributed tracing instrumentation."""

    @abstractmethod
    @contextmanager
    def start_span(self, name: str) -> Generator[SpanPort]: ...
