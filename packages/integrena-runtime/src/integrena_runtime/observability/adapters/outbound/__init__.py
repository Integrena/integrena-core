"""Outbound observability adapters."""

from integrena_runtime.observability.adapters.outbound.noop import (
    NoOpLogger,
    NoOpMetrics,
    NoOpSpan,
    NoOpTracer,
)
from integrena_runtime.observability.adapters.outbound.otel_metrics import OtelMetrics
from integrena_runtime.observability.adapters.outbound.otel_tracer import OtelSpan, OtelTracer
from integrena_runtime.observability.adapters.outbound.structlog_logger import (
    StructlogLogger,
    install_process_exception_hooks,
    scrub_sensitive_fields,
)

__all__ = [
    "NoOpLogger",
    "NoOpMetrics",
    "NoOpSpan",
    "NoOpTracer",
    "OtelMetrics",
    "OtelSpan",
    "OtelTracer",
    "StructlogLogger",
    "install_process_exception_hooks",
    "scrub_sensitive_fields",
]
