"""OpenTelemetry Tracer Adapter — implements TracerPort using the OTel SDK."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor
from opentelemetry.trace import StatusCode
from opentelemetry.util.types import AttributeValue

from integrena_runtime.observability.ports.outbound.tracer_port import SpanPort, TracerPort


class OtelSpan(SpanPort):
    """Wraps an OTel span to conform to SpanPort."""

    def __init__(self, span: trace.Span) -> None:
        self._span = span

    def set_attribute(self, key: str, value: AttributeValue) -> None:
        self._span.set_attribute(key, value)

    def record_exception(self, exception: Exception) -> None:
        self._span.record_exception(exception)

    def set_status_error(self, description: str) -> None:
        self._span.set_status(StatusCode.ERROR, description)


class OtelTracer(TracerPort):
    """OpenTelemetry implementation of TracerPort exporting traces via OTLP gRPC."""

    def __init__(
        self,
        service_name: str,
        otlp_endpoint: str | None = None,
        span_processor: BatchSpanProcessor | SimpleSpanProcessor | None = None,
    ) -> None:
        resource = Resource(attributes={SERVICE_NAME: service_name})
        self._trace_provider = TracerProvider(resource=resource)

        if span_processor is not None:
            self._trace_provider.add_span_processor(span_processor)
        elif otlp_endpoint:
            trace_exporter = OTLPSpanExporter(endpoint=otlp_endpoint)
            self._trace_provider.add_span_processor(BatchSpanProcessor(trace_exporter))

        self._tracer = self._trace_provider.get_tracer(service_name)

    @property
    def trace_provider(self) -> TracerProvider:
        """Return the local provider used by framework instrumentation."""
        return self._trace_provider

    @contextmanager
    def start_span(self, name: str) -> Generator[SpanPort]:
        with self._tracer.start_as_current_span(name) as span:
            yield OtelSpan(span)
