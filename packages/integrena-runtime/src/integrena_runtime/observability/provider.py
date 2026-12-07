"""Immutable DI ObservabilityContainer — zero static mutable singletons."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass

from integrena_runtime.observability.adapters.outbound.noop import (
    NoOpLogger,
    NoOpMetrics,
    NoOpTracer,
)
from integrena_runtime.observability.adapters.outbound.otel_metrics import OtelMetrics
from integrena_runtime.observability.adapters.outbound.otel_tracer import OtelTracer
from integrena_runtime.observability.adapters.outbound.structlog_logger import StructlogLogger
from integrena_runtime.observability.ports.outbound.logger_port import LoggerPort
from integrena_runtime.observability.ports.outbound.metrics_port import MetricsPort
from integrena_runtime.observability.ports.outbound.tracer_port import TracerPort


@dataclass(frozen=True)
class ObservabilityContainer:
    """Immutable Dependency Injection bundle holding TracerPort, MetricsPort, and LoggerPort."""

    tracer: TracerPort
    metrics: MetricsPort
    default_logger: LoggerPort

    @classmethod
    def noop(cls) -> ObservabilityContainer:
        return cls(
            tracer=NoOpTracer(),
            metrics=NoOpMetrics(),
            default_logger=NoOpLogger(),
        )

    @classmethod
    def from_env(
        cls,
        service_name: str,
        environ: Mapping[str, str] | None = None,
    ) -> ObservabilityContainer:
        env = os.environ if environ is None else environ
        otlp_endpoint = env.get("OTEL_EXPORTER_OTLP_ENDPOINT") or env.get("OTLP_ENDPOINT")
        log_level = env.get("INTEGRENA_LOG_LEVEL") or env.get("LOG_LEVEL") or "INFO"
        return cls(
            tracer=OtelTracer(service_name=service_name, otlp_endpoint=otlp_endpoint),
            metrics=OtelMetrics(service_name=service_name, otlp_endpoint=otlp_endpoint),
            default_logger=StructlogLogger(
                name=service_name,
                log_level=log_level,
                service_name=service_name,
            ),
        )

    def logger(self, name: str = "") -> LoggerPort:
        return self.default_logger.bind(logger=name) if name else self.default_logger
