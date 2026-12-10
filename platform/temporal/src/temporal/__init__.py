"""Domain-agnostic Temporal runtime, mTLS connection factory, declarative registry, and Replayer.

Root package eagerly exports ONLY workflow-sandbox-safe contracts, errors, and registry metadata;
host-only I/O symbols (discovery, runtime, replayer, schedules) are lazily resolved via PEP 562
``__getattr__`` so importing workflow-safe helpers from ``temporal`` never triggers sandbox violations.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING

from temporal.contracts import (
    DEFAULT_HISTORY_CONTINUE_AS_NEW_EVENTS,
    EGRESS_TASK_QUEUE_PREFIX,
    HARD_TEMPORAL_GRPC_PAYLOAD_BYTES,
    MAX_TEMPORAL_PAYLOAD_BYTES,
    TemporalActivityFn,
    TemporalConnectionConfig,
    TemporalTlsConfig,
    WorkerPoolSpec,
    WorkflowTaskQueue,
    egress_task_queue,
    validate_temporal_payload_size,
)
from temporal.errors import (
    DEFAULT_MAX_RATE_LIMIT_DELAY_SECONDS,
    build_activity_retry_policy,
    raise_temporal_for_domain_error,
    raise_temporal_non_retryable_error,
    raise_temporal_rate_limit_error,
    raise_temporal_retryable_error,
)
from temporal.registry import (
    ActivityQueueTarget,
    TieredActivityProtocol,
    WorkflowCatalog,
    activity_tier,
    get_activity_tier,
    get_workflow_required_activities,
    get_workflow_tier,
    normalize_activity_queue_target,
    resolve_activity_name,
    resolve_workflow_type_name,
    workflow_tier,
)

if TYPE_CHECKING:
    from temporal.discovery import collect_activities_for_tier, discover_workflow_catalog
    from temporal.replayer import replay_workflow_history_json
    from temporal.runtime import (
        DEFAULT_PASSTHROUGH_MODULES,
        build_sandbox_runner,
        build_temporal_worker,
        connect_temporal_client,
        load_temporal_tls_config,
    )
    from temporal.schedules import (
        ParsedScheduleCadence,
        TemporalScheduleManager,
        parse_schedule_interval,
    )

_LAZY_EXPORTS: dict[str, str] = {
    "DEFAULT_PASSTHROUGH_MODULES": "temporal.runtime",
    "ParsedScheduleCadence": "temporal.schedules",
    "TemporalScheduleManager": "temporal.schedules",
    "build_sandbox_runner": "temporal.runtime",
    "build_temporal_worker": "temporal.runtime",
    "collect_activities_for_tier": "temporal.discovery",
    "connect_temporal_client": "temporal.runtime",
    "discover_workflow_catalog": "temporal.discovery",
    "load_temporal_tls_config": "temporal.runtime",
    "parse_schedule_interval": "temporal.schedules",
    "replay_workflow_history_json": "temporal.replayer",
}


def __getattr__(name: str) -> object:
    target_module = _LAZY_EXPORTS.get(name)
    if target_module is None:
        raise AttributeError(f"module 'temporal' has no attribute {name!r}")
    mod = importlib.import_module(target_module)
    return mod.__dict__[name]


__all__ = [
    "DEFAULT_HISTORY_CONTINUE_AS_NEW_EVENTS",
    "DEFAULT_MAX_RATE_LIMIT_DELAY_SECONDS",
    "DEFAULT_PASSTHROUGH_MODULES",
    "EGRESS_TASK_QUEUE_PREFIX",
    "HARD_TEMPORAL_GRPC_PAYLOAD_BYTES",
    "MAX_TEMPORAL_PAYLOAD_BYTES",
    "ActivityQueueTarget",
    "ParsedScheduleCadence",
    "TemporalActivityFn",
    "TemporalConnectionConfig",
    "TemporalScheduleManager",
    "TemporalTlsConfig",
    "TieredActivityProtocol",
    "WorkerPoolSpec",
    "WorkflowCatalog",
    "WorkflowTaskQueue",
    "activity_tier",
    "build_activity_retry_policy",
    "build_sandbox_runner",
    "build_temporal_worker",
    "collect_activities_for_tier",
    "connect_temporal_client",
    "discover_workflow_catalog",
    "egress_task_queue",
    "get_activity_tier",
    "get_workflow_required_activities",
    "get_workflow_tier",
    "load_temporal_tls_config",
    "normalize_activity_queue_target",
    "parse_schedule_interval",
    "raise_temporal_for_domain_error",
    "raise_temporal_non_retryable_error",
    "raise_temporal_rate_limit_error",
    "raise_temporal_retryable_error",
    "replay_workflow_history_json",
    "resolve_activity_name",
    "resolve_workflow_type_name",
    "validate_temporal_payload_size",
    "workflow_tier",
]
