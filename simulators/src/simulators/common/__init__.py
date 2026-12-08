"""Shared deterministic chaos, payload generation, HTTP helpers, and ASGI transport primitives."""

from simulators.common.asgi_transport import AsgiHttpClientAdapter
from simulators.common.chaos import ChaosDecision, ChaosEngine, ChaosPolicy, FaultMode
from simulators.common.http_helpers import (
    DEFAULT_MAX_JSON_REQUEST_BYTES,
    IDEMPOTENCY_KEY_HEADER,
    IdempotencyReservation,
    IdempotencyTracker,
    evaluate_rest_chaos_response,
    parse_iso_utc,
    parse_json_object,
    parse_non_negative_int,
    validate_bronze_prefix,
    validate_safe_key_segment,
)
from simulators.common.payload_spec import (
    DstTransitionDates,
    ErrorInjectionProfile,
    IntervalGenerationSpec,
    MeterFleetSpec,
    build_meter_fleet,
    deterministic_kwh,
    find_dst_transition_local_times,
    iter_local_dst_day_timestamps,
    iter_utc_interval_timestamps,
    resolve_dst_injection_times,
)

__all__ = [
    "DEFAULT_MAX_JSON_REQUEST_BYTES",
    "IDEMPOTENCY_KEY_HEADER",
    "AsgiHttpClientAdapter",
    "ChaosDecision",
    "ChaosEngine",
    "ChaosPolicy",
    "DstTransitionDates",
    "ErrorInjectionProfile",
    "FaultMode",
    "IdempotencyReservation",
    "IdempotencyTracker",
    "IntervalGenerationSpec",
    "MeterFleetSpec",
    "build_meter_fleet",
    "deterministic_kwh",
    "evaluate_rest_chaos_response",
    "find_dst_transition_local_times",
    "iter_local_dst_day_timestamps",
    "iter_utc_interval_timestamps",
    "parse_iso_utc",
    "parse_json_object",
    "parse_non_negative_int",
    "resolve_dst_injection_times",
    "validate_bronze_prefix",
    "validate_safe_key_segment",
]
