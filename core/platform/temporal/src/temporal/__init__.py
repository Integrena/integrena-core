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
    StreamBatchMessageDto,
    StreamBatchWorkflowInput,
    StreamBatchWorkflowOutcome,
    StreamCorrelationResolverPort,
    StreamDispatchMode,
    StreamMessageCoordinateDto,
    StreamSignalTarget,
    TemporalActivityFn,
    TemporalConnectionConfig,
    TemporalTlsConfig,
    WorkerPoolSpec,
    WorkflowCatalogEntryDto,
    WorkflowCategory,
    WorkflowTaskQueue,
    WorkflowTriggerKind,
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
    get_activity_tiers,
    get_workflow_required_activities,
    get_workflow_tier,
    normalize_activity_queue_target,
    normalize_activity_queue_targets,
    resolve_activity_name,
    resolve_workflow_type_name,
    workflow_tier,
)
from temporal.tenancy_contracts import (
    TEMPORAL_UNPREFIXED_SYSTEM_PREFIXES,
    WorkflowTenantScopePort,
    strip_tenant_workflow_prefix,
)

if TYPE_CHECKING:
    from temporal.discovery import collect_activities_for_tier, discover_workflow_catalog
    from temporal.inspector import (
        TemporalWorkflowInspector,
        WorkflowExecutionDetail,
        WorkflowExecutionPage,
        WorkflowExecutionStatus,
        WorkflowExecutionSummary,
        WorkflowSchedulePage,
        WorkflowScheduleSummary,
        WorkflowTimelineStep,
        WorkflowTimelineStepKind,
        WorkflowTimelineStepStatus,
        build_visibility_query,
        decode_next_page_token,
        encode_next_page_token,
    )
    from temporal.pools import (
        DEFAULT_EGRESS_RATE_LIMIT_RPS,
        build_batch_worker,
        build_critical_worker,
        build_default_worker,
        build_egress_worker,
        build_tier_worker,
    )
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
    "DEFAULT_EGRESS_RATE_LIMIT_RPS": "temporal.pools",
    "DEFAULT_PASSTHROUGH_MODULES": "temporal.runtime",
    "ParsedScheduleCadence": "temporal.schedules",
    "TemporalScheduleManager": "temporal.schedules",
    "TemporalWorkflowInspector": "temporal.inspector",
    "WorkflowExecutionDetail": "temporal.inspector",
    "WorkflowExecutionPage": "temporal.inspector",
    "WorkflowExecutionStatus": "temporal.inspector",
    "WorkflowExecutionSummary": "temporal.inspector",
    "WorkflowSchedulePage": "temporal.inspector",
    "WorkflowScheduleSummary": "temporal.inspector",
    "WorkflowTimelineStep": "temporal.inspector",
    "WorkflowTimelineStepKind": "temporal.inspector",
    "WorkflowTimelineStepStatus": "temporal.inspector",
    "build_activity_retry_policy": "temporal.errors",
    "build_batch_worker": "temporal.pools",
    "build_critical_worker": "temporal.pools",
    "build_default_worker": "temporal.pools",
    "build_egress_worker": "temporal.pools",
    "build_sandbox_runner": "temporal.runtime",
    "build_temporal_worker": "temporal.runtime",
    "build_tier_worker": "temporal.pools",
    "build_visibility_query": "temporal.inspector",
    "collect_activities_for_tier": "temporal.discovery",
    "connect_temporal_client": "temporal.runtime",
    "decode_next_page_token": "temporal.inspector",
    "discover_workflow_catalog": "temporal.discovery",
    "encode_next_page_token": "temporal.inspector",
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
    "DEFAULT_EGRESS_RATE_LIMIT_RPS",
    "DEFAULT_HISTORY_CONTINUE_AS_NEW_EVENTS",
    "DEFAULT_MAX_RATE_LIMIT_DELAY_SECONDS",
    "DEFAULT_PASSTHROUGH_MODULES",
    "EGRESS_TASK_QUEUE_PREFIX",
    "HARD_TEMPORAL_GRPC_PAYLOAD_BYTES",
    "MAX_TEMPORAL_PAYLOAD_BYTES",
    "TEMPORAL_UNPREFIXED_SYSTEM_PREFIXES",
    "ActivityQueueTarget",
    "ParsedScheduleCadence",
    "StreamBatchMessageDto",
    "StreamBatchWorkflowInput",
    "StreamBatchWorkflowOutcome",
    "StreamCorrelationResolverPort",
    "StreamDispatchMode",
    "StreamMessageCoordinateDto",
    "StreamSignalTarget",
    "TemporalActivityFn",
    "TemporalConnectionConfig",
    "TemporalScheduleManager",
    "TemporalTlsConfig",
    "TemporalWorkflowInspector",
    "TieredActivityProtocol",
    "WorkerPoolSpec",
    "WorkflowCatalog",
    "WorkflowCatalogEntryDto",
    "WorkflowCategory",
    "WorkflowExecutionDetail",
    "WorkflowExecutionPage",
    "WorkflowExecutionStatus",
    "WorkflowExecutionSummary",
    "WorkflowSchedulePage",
    "WorkflowScheduleSummary",
    "WorkflowTaskQueue",
    "WorkflowTenantScopePort",
    "WorkflowTimelineStep",
    "WorkflowTimelineStepKind",
    "WorkflowTimelineStepStatus",
    "WorkflowTriggerKind",
    "activity_tier",
    "build_activity_retry_policy",
    "build_batch_worker",
    "build_critical_worker",
    "build_default_worker",
    "build_egress_worker",
    "build_sandbox_runner",
    "build_temporal_worker",
    "build_tier_worker",
    "build_visibility_query",
    "collect_activities_for_tier",
    "connect_temporal_client",
    "decode_next_page_token",
    "discover_workflow_catalog",
    "egress_task_queue",
    "encode_next_page_token",
    "get_activity_tiers",
    "get_workflow_required_activities",
    "get_workflow_tier",
    "load_temporal_tls_config",
    "normalize_activity_queue_target",
    "normalize_activity_queue_targets",
    "parse_schedule_interval",
    "raise_temporal_for_domain_error",
    "raise_temporal_non_retryable_error",
    "raise_temporal_rate_limit_error",
    "raise_temporal_retryable_error",
    "replay_workflow_history_json",
    "resolve_activity_name",
    "resolve_workflow_type_name",
    "strip_tenant_workflow_prefix",
    "validate_temporal_payload_size",
    "workflow_tier",
]
