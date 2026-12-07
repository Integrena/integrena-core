"""structlog Adapter — implements LoggerPort with OTel trace correlation & secret scrubbing."""

from __future__ import annotations

import sys
import threading
import types

import structlog
from opentelemetry import trace
from structlog.typing import EventDict, FilteringBoundLogger, WrappedLogger

from integrena_runtime.observability.ports.outbound.logger_port import LoggerPort

_REDACTED = "[REDACTED]"
_SENSITIVE_KEY_TOKENS: tuple[str, ...] = (
    "password",
    "passwd",
    "secret",
    "token",
    "authorization",
    "api_key",
    "apikey",
    "private_key",
    "client_secret",
    "database_url",
    "dsn",
)
_LEVEL_FILTER_MAP: dict[str, int] = {
    "DEBUG": 10,
    "INFO": 20,
    "WARNING": 30,
    "ERROR": 40,
    "CRITICAL": 50,
}


def _is_sensitive_key(key: str) -> bool:
    lowered = key.lower()
    return any(token in lowered for token in _SENSITIVE_KEY_TOKENS)


def _scrub_mapping(data: dict[str, object]) -> dict[str, object]:
    cleaned: dict[str, object] = {}
    for key, value in data.items():
        if _is_sensitive_key(key):
            cleaned[key] = _REDACTED
        elif isinstance(value, dict):
            cleaned[key] = _scrub_mapping(value)
        else:
            cleaned[key] = value
    return cleaned


def scrub_sensitive_fields(
    _logger: WrappedLogger, _method_name: str, event_dict: EventDict
) -> EventDict:
    """structlog processor redacting credential and secret keys before emission."""
    for key in list(event_dict.keys()):
        if _is_sensitive_key(key):
            event_dict[key] = _REDACTED
        elif isinstance(event_dict[key], dict):
            event_dict[key] = _scrub_mapping(event_dict[key])
    return event_dict


def _inject_trace_context(_logger: WrappedLogger, _method: str, event_dict: EventDict) -> EventDict:
    """structlog processor injecting active OTel trace_id/span_id for log-trace correlation."""
    span = trace.get_current_span()
    if span and span.is_recording():
        ctx = span.get_span_context()
        event_dict["trace_id"] = format(ctx.trace_id, "032x")
        event_dict["span_id"] = format(ctx.span_id, "016x")
    return event_dict


def _handle_uncaught_exception(
    exc_type: type[BaseException],
    exc_value: BaseException,
    exc_traceback: types.TracebackType | None,
) -> None:
    if issubclass(exc_type, (KeyboardInterrupt, SystemExit)):
        sys.__excepthook__(exc_type, exc_value, exc_traceback)
        return
    logger = structlog.get_logger("uncaught_exception")
    logger.critical("uncaught_exception", exc_info=(exc_type, exc_value, exc_traceback))


def _handle_uncaught_thread_exception(args: threading.ExceptHookArgs) -> None:
    if issubclass(args.exc_type, (KeyboardInterrupt, SystemExit)):
        if args.exc_value is not None:
            sys.__excepthook__(args.exc_type, args.exc_value, args.exc_traceback)
        return
    logger = structlog.get_logger("uncaught_thread_exception")
    logger.critical(
        "uncaught_thread_exception",
        thread_name=args.thread.name if args.thread else "unknown",
        exc_info=(args.exc_type, args.exc_value, args.exc_traceback),
    )


def install_process_exception_hooks() -> None:
    """Explicitly install process-wide uncaught exception hooks in container entrypoints."""
    sys.excepthook = _handle_uncaught_exception
    threading.excepthook = _handle_uncaught_thread_exception


def _configure_structlog(log_level: str) -> None:
    log_level_int = _LEVEL_FILTER_MAP.get(log_level.upper(), 20)
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            _inject_trace_context,
            scrub_sensitive_fields,
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.UnicodeDecoder(),
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(log_level_int),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(sys.stdout),
    )


class StructlogLogger(LoggerPort):
    """structlog implementation of LoggerPort with OTel correlation and secret scrubbing."""

    def __init__(
        self,
        name: str,
        log_level: str = "INFO",
        service_name: str | None = None,
        _bound_logger: FilteringBoundLogger | None = None,
    ) -> None:
        if _bound_logger is None:
            _configure_structlog(log_level)
            if service_name:
                structlog.contextvars.bind_contextvars(service=service_name)
        self._logger: FilteringBoundLogger = _bound_logger or structlog.get_logger(logger_name=name)

    def debug(self, event: str, **kwargs: object) -> None:
        self._logger.debug(event, **kwargs)

    def info(self, event: str, **kwargs: object) -> None:
        self._logger.info(event, **kwargs)

    def warning(self, event: str, **kwargs: object) -> None:
        self._logger.warning(event, **kwargs)

    def error(self, event: str, **kwargs: object) -> None:
        self._logger.error(event, **kwargs)

    def exception(self, event: str, **kwargs: object) -> None:
        self._logger.exception(event, **kwargs)

    def bind(self, **kwargs: object) -> StructlogLogger:
        bound = self._logger.bind(**kwargs)
        return StructlogLogger(name="", _bound_logger=bound)
