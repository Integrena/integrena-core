"""No-op adapters for all three observability ports (unit tests and offline local runs)."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager

from opentelemetry.util.types import AttributeValue

from integrena_runtime.observability.ports.outbound.logger_port import LoggerPort
from integrena_runtime.observability.ports.outbound.metrics_port import MetricsPort
from integrena_runtime.observability.ports.outbound.tracer_port import SpanPort, TracerPort


class NoOpSpan(SpanPort):
    def set_attribute(self, key: str, value: AttributeValue) -> None:
        pass

    def record_exception(self, exception: Exception) -> None:
        pass

    def set_status_error(self, description: str) -> None:
        pass


class NoOpTracer(TracerPort):
    @contextmanager
    def start_span(self, name: str) -> Generator[SpanPort]:
        yield NoOpSpan()


class NoOpMetrics(MetricsPort):
    def increment(
        self, name: str, value: float = 1.0, labels: dict[str, str] | None = None
    ) -> None:
        pass

    def observe(self, name: str, value: float, labels: dict[str, str] | None = None) -> None:
        pass


class NoOpLogger(LoggerPort):
    def debug(self, event: str, **kwargs: object) -> None:
        pass

    def info(self, event: str, **kwargs: object) -> None:
        pass

    def warning(self, event: str, **kwargs: object) -> None:
        pass

    def error(self, event: str, **kwargs: object) -> None:
        pass

    def exception(self, event: str, **kwargs: object) -> None:
        pass

    def bind(self, **kwargs: object) -> NoOpLogger:
        return self
