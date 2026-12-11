"""Domain-agnostic workload-tier Temporal worker pool factories (critical, default, batch, egress).

Zero hardcoded workflow classes or activity method lists: workflows are resolved declaratively
from ``WorkflowCatalog`` (via ``@workflow_tier``) and activities are extracted from injected
handler instances via ``collect_activities_for_tier`` (via ``@activity_tier``). Both catalog
and ``extra_workflows`` / ``extra_activities`` undergo identical tier, uniqueness, and
``required_activities`` fail-fast validation at worker construction time.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence

from temporalio.client import Client
from temporalio.worker import Interceptor as WorkerInterceptor
from temporalio.worker import Worker

from energy import workflows as energy_workflows
from energy.workflows import ENERGY_PASSTHROUGH_MODULES as ENERGY_PASSTHROUGH_MODULES
from notification import NOTIFICATION_PASSTHROUGH_MODULES
from notification.temporal import workflows as notification_workflows
from temporal import (
    ActivityQueueTarget,
    TemporalActivityFn,
    WorkerPoolSpec,
    WorkflowCatalog,
    WorkflowTaskQueue,
    build_temporal_worker,
    collect_activities_for_tier,
    discover_workflow_catalog,
    egress_task_queue,
    get_activity_tiers,
    get_workflow_tier,
    resolve_activity_name,
    resolve_workflow_type_name,
)

DEFAULT_EGRESS_RATE_LIMIT_RPS: float = 25.0


def default_cell_workflow_catalog() -> WorkflowCatalog:
    """Declaratively discover all ``@workflow_tier`` workflows in Energy + Platform Notification."""
    return discover_workflow_catalog(energy_workflows, notification_workflows)


def _resolve_catalog(workflow_catalog: WorkflowCatalog | None) -> WorkflowCatalog:
    return workflow_catalog if workflow_catalog is not None else default_cell_workflow_catalog()


def _merge_tier_catalog(
    catalog: WorkflowCatalog,
    tier: WorkflowTaskQueue,
    extra_workflows: Sequence[type[object]],
) -> WorkflowCatalog:
    """Validate ``extra_workflows`` for ``tier`` and merge into an immutable ``WorkflowCatalog``."""
    if not extra_workflows:
        return catalog
    for wf_cls in extra_workflows:
        if not isinstance(wf_cls, type):
            raise TypeError(f"extra_workflows entries must be classes, got {type(wf_cls).__name__}")
        wf_name = resolve_workflow_type_name(wf_cls)
        if wf_name is None:
            raise ValueError(
                f"Extra workflow class '{wf_cls.__qualname__}' is missing @workflow.defn."
            )
        declared_tier = get_workflow_tier(wf_cls)
        if declared_tier is None:
            raise ValueError(
                f"Extra workflow '{wf_name}' ({wf_cls.__qualname__}) is missing "
                f"@workflow_tier(WorkflowTaskQueue.{tier.name})."
            )
        if declared_tier is not tier:
            raise ValueError(
                f"Extra workflow '{wf_name}' declares tier '{declared_tier.value}' and cannot "
                f"be registered on '{tier.value}' worker pool."
            )
    return WorkflowCatalog.from_workflows((*catalog.workflows_for_tier(tier), *extra_workflows))


def _merge_tier_activities(
    activity_handlers: Sequence[object],
    target: ActivityQueueTarget,
    extra_activities: Sequence[TemporalActivityFn],
) -> tuple[TemporalActivityFn, ...]:
    """Collect handler activities for ``target`` and validate/merge ``extra_activities``."""
    collected = collect_activities_for_tier(activity_handlers, target)
    if not extra_activities:
        return collected
    seen_names: set[str] = {
        name for fn in collected if (name := resolve_activity_name(fn)) is not None
    }
    validated_extra: list[TemporalActivityFn] = []
    for fn in extra_activities:
        act_name = resolve_activity_name(fn)
        if act_name is None:
            raise ValueError(f"Extra activity callable {fn!r} is missing @activity.defn.")
        declared_targets = get_activity_tiers(fn)
        if declared_targets and target not in declared_targets:
            declared_str = ", ".join(t.value for t in declared_targets)
            raise ValueError(
                f"Extra activity '{act_name}' declares target '{declared_str}' and "
                f"cannot be registered on '{target.value}' worker pool."
            )
        if act_name in seen_names:
            raise ValueError(
                f"Duplicate Temporal activity name '{act_name}' registered on "
                f"'{target.value}' worker pool."
            )
        seen_names.add(act_name)
        validated_extra.append(fn)
    return (*collected, *validated_extra)


def _build_tier_worker(
    *,
    client: Client,
    tier: WorkflowTaskQueue,
    max_concurrent_activities: int,
    max_concurrent_workflow_tasks: int,
    activity_handlers: Sequence[object],
    workflow_catalog: WorkflowCatalog | None,
    graceful_shutdown_timeout_seconds: float,
    build_id: str | None,
    identity: str | None,
    interceptors: Sequence[WorkerInterceptor],
    on_fatal_error: Callable[[BaseException], Awaitable[None]] | None,
    extra_workflows: Sequence[type[object]],
    extra_activities: Sequence[TemporalActivityFn],
    extra_passthrough_modules: Sequence[str],
) -> Worker:
    effective_catalog = _merge_tier_catalog(
        _resolve_catalog(workflow_catalog),
        tier,
        extra_workflows,
    )
    target = ActivityQueueTarget(tier.value)
    spec = WorkerPoolSpec(
        task_queue=tier.value,
        max_concurrent_activities=max_concurrent_activities,
        max_concurrent_workflow_tasks=max_concurrent_workflow_tasks,
        graceful_shutdown_timeout_seconds=graceful_shutdown_timeout_seconds,
        build_id=build_id,
        identity=identity,
    )
    workflows = effective_catalog.workflows_for_tier(tier)
    activities = _merge_tier_activities(activity_handlers, target, extra_activities)
    effective_catalog.validate_activities_for_tier(tier, activities)
    return build_temporal_worker(
        client=client,
        pool_spec=spec,
        workflows=workflows,
        activities=activities,
        interceptors=interceptors,
        on_fatal_error=on_fatal_error,
        passthrough_modules=(
            *ENERGY_PASSTHROUGH_MODULES,
            *NOTIFICATION_PASSTHROUGH_MODULES,
            *extra_passthrough_modules,
        ),
    )


def build_critical_worker(
    *,
    client: Client,
    activity_handlers: Sequence[object] = (),
    workflow_catalog: WorkflowCatalog | None = None,
    max_concurrent_activities: int = 16,
    graceful_shutdown_timeout_seconds: float = 30.0,
    build_id: str | None = None,
    identity: str | None = None,
    interceptors: Sequence[WorkerInterceptor] = (),
    on_fatal_error: Callable[[BaseException], Awaitable[None]] | None = None,
    extra_workflows: Sequence[type[object]] = (),
    extra_activities: Sequence[TemporalActivityFn] = (),
    extra_passthrough_modules: Sequence[str] = (),
) -> Worker:
    """Build the strict-SLA ``critical`` workload-tier worker pool."""
    return _build_tier_worker(
        client=client,
        tier=WorkflowTaskQueue.CRITICAL,
        max_concurrent_activities=max_concurrent_activities,
        max_concurrent_workflow_tasks=32,
        activity_handlers=activity_handlers,
        workflow_catalog=workflow_catalog,
        graceful_shutdown_timeout_seconds=graceful_shutdown_timeout_seconds,
        build_id=build_id,
        identity=identity,
        interceptors=interceptors,
        on_fatal_error=on_fatal_error,
        extra_workflows=extra_workflows,
        extra_activities=extra_activities,
        extra_passthrough_modules=extra_passthrough_modules,
    )


def build_batch_worker(
    *,
    client: Client,
    activity_handlers: Sequence[object] = (),
    workflow_catalog: WorkflowCatalog | None = None,
    max_concurrent_activities: int = 8,
    graceful_shutdown_timeout_seconds: float = 30.0,
    build_id: str | None = None,
    identity: str | None = None,
    interceptors: Sequence[WorkerInterceptor] = (),
    on_fatal_error: Callable[[BaseException], Awaitable[None]] | None = None,
    extra_workflows: Sequence[type[object]] = (),
    extra_activities: Sequence[TemporalActivityFn] = (),
    extra_passthrough_modules: Sequence[str] = (),
) -> Worker:
    """Build the high-RAM, throughput-oriented ``batch`` workload-tier worker pool."""
    return _build_tier_worker(
        client=client,
        tier=WorkflowTaskQueue.BATCH,
        max_concurrent_activities=max_concurrent_activities,
        max_concurrent_workflow_tasks=16,
        activity_handlers=activity_handlers,
        workflow_catalog=workflow_catalog,
        graceful_shutdown_timeout_seconds=graceful_shutdown_timeout_seconds,
        build_id=build_id,
        identity=identity,
        interceptors=interceptors,
        on_fatal_error=on_fatal_error,
        extra_workflows=extra_workflows,
        extra_activities=extra_activities,
        extra_passthrough_modules=extra_passthrough_modules,
    )


def build_default_worker(
    *,
    client: Client,
    activity_handlers: Sequence[object] = (),
    workflow_catalog: WorkflowCatalog | None = None,
    max_concurrent_activities: int = 32,
    graceful_shutdown_timeout_seconds: float = 30.0,
    build_id: str | None = None,
    identity: str | None = None,
    interceptors: Sequence[WorkerInterceptor] = (),
    on_fatal_error: Callable[[BaseException], Awaitable[None]] | None = None,
    extra_workflows: Sequence[type[object]] = (),
    extra_activities: Sequence[TemporalActivityFn] = (),
    extra_passthrough_modules: Sequence[str] = (),
) -> Worker:
    """Build the general-purpose ``default`` workload-tier worker pool."""
    return _build_tier_worker(
        client=client,
        tier=WorkflowTaskQueue.DEFAULT,
        max_concurrent_activities=max_concurrent_activities,
        max_concurrent_workflow_tasks=64,
        activity_handlers=activity_handlers,
        workflow_catalog=workflow_catalog,
        graceful_shutdown_timeout_seconds=graceful_shutdown_timeout_seconds,
        build_id=build_id,
        identity=identity,
        interceptors=interceptors,
        on_fatal_error=on_fatal_error,
        extra_workflows=extra_workflows,
        extra_activities=extra_activities,
        extra_passthrough_modules=extra_passthrough_modules,
    )


def build_egress_worker(
    *,
    client: Client,
    connection_slug: str,
    activity_handlers: Sequence[object] = (),
    max_requests_per_second: float | None = None,
    max_concurrent_activities: int = 16,
    graceful_shutdown_timeout_seconds: float = 30.0,
    build_id: str | None = None,
    identity: str | None = None,
    interceptors: Sequence[WorkerInterceptor] = (),
    on_fatal_error: Callable[[BaseException], Awaitable[None]] | None = None,
    extra_activities: Sequence[TemporalActivityFn] = (),
    extra_passthrough_modules: Sequence[str] = (),
) -> Worker:
    """Build a dedicated per-connection rate-limited egress worker on ``egress.<slug>``."""
    rate_limit = (
        max_requests_per_second
        if max_requests_per_second is not None
        else DEFAULT_EGRESS_RATE_LIMIT_RPS
    )
    spec = WorkerPoolSpec(
        task_queue=egress_task_queue(connection_slug),
        max_concurrent_activities=max_concurrent_activities,
        max_concurrent_workflow_tasks=16,
        max_task_queue_activities_per_second=rate_limit,
        graceful_shutdown_timeout_seconds=graceful_shutdown_timeout_seconds,
        build_id=build_id,
        identity=identity,
    )
    activities = _merge_tier_activities(
        activity_handlers, ActivityQueueTarget.EGRESS, extra_activities
    )
    return build_temporal_worker(
        client=client,
        pool_spec=spec,
        workflows=(),
        activities=activities,
        interceptors=interceptors,
        on_fatal_error=on_fatal_error,
        passthrough_modules=(
            *ENERGY_PASSTHROUGH_MODULES,
            *NOTIFICATION_PASSTHROUGH_MODULES,
            *extra_passthrough_modules,
        ),
    )
