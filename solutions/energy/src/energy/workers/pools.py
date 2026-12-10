"""Domain-agnostic workload-tier Temporal worker pool factories (critical, default, batch, egress)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence

from temporalio.client import Client
from temporalio.worker import Interceptor as WorkerInterceptor
from temporalio.worker import Worker

from energy.activities import (
    ConnectionEntitySyncActivities,
    GemCrosswalkActivities,
    MdmExtractActivities,
    MeterAssetSyncActivities,
    ReplayActivities,
    ServiceOrderSyncActivities,
    StormEscalationActivities,
    WorkOrderSyncActivities,
)
from energy.workflows import (
    ConnectionEntitySyncWorkflow,
    HesVendorExtractChildWorkflow,
    MdmHesExtractWorkflow,
    MeterAssetSyncWorkflow,
    OutageEscalationSweepWorkflow,
    ReplayWorkflow,
    ServiceOrderSyncWorkflow,
    WorkOrderSyncWorkflow,
)
from temporal import (
    TemporalActivityFn,
    WorkerPoolSpec,
    WorkflowTaskQueue,
    build_temporal_worker,
    egress_task_queue,
)

ENERGY_PASSTHROUGH_MODULES: tuple[str, ...] = ("canonical", "energy.contracts")
DEFAULT_EGRESS_RATE_LIMIT_RPS: float = 25.0


def build_critical_worker(
    *,
    client: Client,
    activities: StormEscalationActivities,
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
    spec = WorkerPoolSpec(
        task_queue=WorkflowTaskQueue.CRITICAL.value,
        max_concurrent_activities=max_concurrent_activities,
        max_concurrent_workflow_tasks=32,
        graceful_shutdown_timeout_seconds=graceful_shutdown_timeout_seconds,
        build_id=build_id,
        identity=identity,
    )
    return build_temporal_worker(
        client=client,
        pool_spec=spec,
        workflows=(OutageEscalationSweepWorkflow, *extra_workflows),
        activities=(activities.sweep_overdue_open_outages, *extra_activities),
        interceptors=interceptors,
        on_fatal_error=on_fatal_error,
        passthrough_modules=(*ENERGY_PASSTHROUGH_MODULES, *extra_passthrough_modules),
    )


def build_batch_worker(
    *,
    client: Client,
    mdm_activities: MdmExtractActivities,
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
    spec = WorkerPoolSpec(
        task_queue=WorkflowTaskQueue.BATCH.value,
        max_concurrent_activities=max_concurrent_activities,
        max_concurrent_workflow_tasks=16,
        graceful_shutdown_timeout_seconds=graceful_shutdown_timeout_seconds,
        build_id=build_id,
        identity=identity,
    )
    return build_temporal_worker(
        client=client,
        pool_spec=spec,
        workflows=extra_workflows,
        activities=(
            mdm_activities.deliver_silver_slice_to_mdm,
            mdm_activities.deliver_consolidated_batches_to_mdm,
            *extra_activities,
        ),
        interceptors=interceptors,
        on_fatal_error=on_fatal_error,
        passthrough_modules=(*ENERGY_PASSTHROUGH_MODULES, *extra_passthrough_modules),
    )


def build_default_worker(
    *,
    client: Client,
    mdm_activities: MdmExtractActivities | None = None,
    gem_activities: GemCrosswalkActivities | None = None,
    service_order_activities: ServiceOrderSyncActivities | None = None,
    work_order_activities: WorkOrderSyncActivities | None = None,
    meter_asset_activities: MeterAssetSyncActivities | None = None,
    replay_activities: ReplayActivities | None = None,
    connection_entity_sync_activities: ConnectionEntitySyncActivities | None = None,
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
    has_erp_sync = any(
        (
            service_order_activities is not None,
            work_order_activities is not None,
            meter_asset_activities is not None,
        )
    )
    if has_erp_sync and gem_activities is None and not extra_activities:
        raise ValueError(
            "gem_activities is required when registering ERP sync workflows on the default tier "
            "(required by energy.check_parent_gem_link)."
        )

    spec = WorkerPoolSpec(
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        max_concurrent_activities=max_concurrent_activities,
        max_concurrent_workflow_tasks=64,
        graceful_shutdown_timeout_seconds=graceful_shutdown_timeout_seconds,
        build_id=build_id,
        identity=identity,
    )
    workflows: list[type[object]] = []
    activities: list[TemporalActivityFn] = []
    if mdm_activities is not None:
        workflows.extend((MdmHesExtractWorkflow, HesVendorExtractChildWorkflow))
        activities.extend(
            (
                mdm_activities.resolve_and_plan_hes_slices,
                mdm_activities.finalize_extraction_job,
            )
        )
    if gem_activities is not None:
        activities.append(gem_activities.check_parent_gem_link)
    if service_order_activities is not None:
        workflows.append(ServiceOrderSyncWorkflow)
        activities.append(service_order_activities.sync_service_order)
    if work_order_activities is not None:
        workflows.append(WorkOrderSyncWorkflow)
        activities.append(work_order_activities.sync_work_order)
    if meter_asset_activities is not None:
        workflows.append(MeterAssetSyncWorkflow)
        activities.append(meter_asset_activities.sync_meter_asset)
    if replay_activities is not None:
        workflows.append(ReplayWorkflow)
        activities.append(replay_activities.execute_replay)
    if connection_entity_sync_activities is not None:
        workflows.append(ConnectionEntitySyncWorkflow)
        activities.append(connection_entity_sync_activities.execute_connection_entity_sync)
    workflows.extend(extra_workflows)
    activities.extend(extra_activities)
    return build_temporal_worker(
        client=client,
        pool_spec=spec,
        workflows=workflows,
        activities=activities,
        interceptors=interceptors,
        on_fatal_error=on_fatal_error,
        passthrough_modules=(*ENERGY_PASSTHROUGH_MODULES, *extra_passthrough_modules),
    )


def build_egress_worker(
    *,
    client: Client,
    connection_slug: str,
    mdm_activities: MdmExtractActivities,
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
    return build_temporal_worker(
        client=client,
        pool_spec=spec,
        workflows=(),
        activities=(mdm_activities.dispatch_hes_extract_slice, *extra_activities),
        interceptors=interceptors,
        on_fatal_error=on_fatal_error,
        passthrough_modules=(*ENERGY_PASSTHROUGH_MODULES, *extra_passthrough_modules),
    )
