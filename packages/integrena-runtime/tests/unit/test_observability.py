"""Unit tests for ported Hexagonal observability ports, OTel adapters, and secret scrubbing."""

from __future__ import annotations

from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from integrena_runtime.observability import (
    NoOpLogger,
    NoOpMetrics,
    NoOpTracer,
    ObservabilityContainer,
    OtelMetrics,
    OtelTracer,
    StructlogLogger,
    scrub_sensitive_fields,
)


def test_noop_adapters_execute_cleanly() -> None:
    tracer = NoOpTracer()
    with tracer.start_span("test.op") as span:
        span.set_attribute("meter_serial", "MTR-1")
        span.record_exception(ValueError("boom"))
        span.set_status_error("failed")
    metrics = NoOpMetrics()
    metrics.increment("batches_total", 1.0, {"vendor": "zonos"})
    metrics.observe("batch_seconds", 0.25, {"vendor": "zonos"})
    logger = NoOpLogger().bind(utility_id="acme")
    logger.debug("d")
    logger.info("i")
    logger.warning("w")
    logger.error("e")
    logger.exception("ex")


def test_otel_tracer_records_span_attributes() -> None:
    exporter = InMemorySpanExporter()
    tracer = OtelTracer(
        service_name="integrena-test",
        span_processor=SimpleSpanProcessor(exporter),
    )
    assert tracer.trace_provider is not None
    with tracer.start_span("ami.parse_batch") as span:
        span.set_attribute("batch_id", "ig_bat_01")
        span.record_exception(RuntimeError("parse_err"))
        span.set_status_error("bad row")

    finished = exporter.get_finished_spans()
    assert len(finished) == 1
    assert finished[0].name == "ami.parse_batch"
    assert finished[0].attributes is not None
    assert finished[0].attributes["batch_id"] == "ig_bat_01"


def test_otel_metrics_records_counter_histogram_instruments() -> None:
    reader = InMemoryMetricReader()
    metrics = OtelMetrics(service_name="integrena-test", metric_reader=reader)
    assert metrics.meter_provider is not None
    metrics.increment("ami_rows_total", 100.0, {"vendor": "zonos"})
    metrics.increment("ami_rows_total", 50.0, {"vendor": "zonos"})
    metrics.observe("ami_batch_duration_s", 0.42, {"vendor": "zonos"})

    data = reader.get_metrics_data()
    assert data is not None
    metric_names = {
        m.name for rm in data.resource_metrics for sm in rm.scope_metrics for m in sm.metrics
    }
    assert "ami_rows_total" in metric_names
    assert "ami_batch_duration_s" in metric_names


def test_structlog_logger_scrubs_nested_secrets() -> None:
    payload: dict[str, object] = {
        "event": "db_connect",
        "utility_id": "acme",
        "database_url": "postgresql://u:secret@pg/db",
        "nested": {"client_secret": "s3cr3t", "hes": "itron"},
    }
    scrubbed = scrub_sensitive_fields(None, "info", payload)
    assert scrubbed["database_url"] == "[REDACTED]"
    assert scrubbed["nested"] == {"client_secret": "[REDACTED]", "hes": "itron"}

    logger = StructlogLogger(name="test", log_level="DEBUG", service_name="integrena-api")
    bound = logger.bind(batch_id="ig_bat_01")
    bound.debug("dbg")
    bound.info("ok")
    bound.warning("warn")
    bound.error("err")


def test_observability_container_supports_di_factories() -> None:
    noop_container = ObservabilityContainer.noop()
    assert isinstance(noop_container.tracer, NoOpTracer)
    assert isinstance(noop_container.metrics, NoOpMetrics)
    assert isinstance(noop_container.logger("ami"), NoOpLogger)

    env_container = ObservabilityContainer.from_env(
        "integrena-api",
        environ={"INTEGRENA_LOG_LEVEL": "INFO"},
    )
    assert isinstance(env_container.tracer, OtelTracer)
    assert isinstance(env_container.metrics, OtelMetrics)
    assert isinstance(env_container.logger("api"), StructlogLogger)
