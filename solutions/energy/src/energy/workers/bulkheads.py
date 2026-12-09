"""Physically isolated Energy bulkhead Temporal worker pool factories (storm, bulk, command, per-HES)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence

from temporalio.client import Client
from temporalio.worker import Interceptor as WorkerInterceptor
from temporalio.worker import Worker

from canonical import HesVendor
from energy.activities import (
    GemCrosswalkActivities,
    MasterDataSyncActivities,
    MdmExtractActivities,
    MeterAssetSyncActivities,
    ReplayActivities,
    ServiceOrderSyncActivities,
    StormEscalationActivities,
    WorkOrderSyncActivities,
)
from energy.contracts import UtilityTaskQueue, hes_task_queue_for
from energy.workflows import (
    HesVendorExtractChildWorkflow,
    MasterDataSyncWorkflow,
    MdmHesExtractWorkflow,
    MeterAssetSyncWorkflow,
    OutageEscalationSweepWorkflow,
    ReplayWorkflow,
    ServiceOrderSyncWorkflow,
    WorkOrderSyncWorkflow,
)
from temporal import TemporalActivityFn, WorkerPoolSpec, build_temporal_worker

ENERGY_PASSTHROUGH_MODULES: tuple[str, ...] = ("energy.contracts",)

DEFAULT_HES_RATE_LIMITS_PER_SEC: dict[str, float] = {
    HesVendor.LANDIS_GYR.value: 100.0,
    HesVendor.ITRON.value: 10.0,
    HesVendor.SIEMENS.value: 50.0,
    HesVendor.ZONOS.value: 50.0,
    HesVendor.SENSUS.value: 50.0,
}


def build_storm_escalation_worker(
    *,
    client: Client,
    activities: StormEscalationActivities,
    max_concurrent_activities: int = 16,
    graceful_shutdown_timeout_seconds: float = 30.0,
    build_id: str | None = None,
    identity: str | None = None,
    interceptors: Sequence[WorkerInterceptor] = (),
    on_fatal_error: Callable[[BaseException], Awaitable[None]] | None = None,
    extra_passthrough_modules: Sequence[str] = (),
) -> Worker:
    """Build Worker Pool 1: Storm escalation sweeps isolated on ``storm-escalations``."""
    spec = WorkerPoolSpec(
        task_queue=UtilityTaskQueue.STORM_ESCALATIONS.value,
        max_concurrent_activities=max_concurrent_activities,
        max_concurrent_workflow_tasks=32,
        graceful_shutdown_timeout_seconds=graceful_shutdown_timeout_seconds,
        build_id=build_id,
        identity=identity,
    )
    return build_temporal_worker(
        client=client,
        pool_spec=spec,
        workflows=(OutageEscalationSweepWorkflow,),
        activities=(activities.sweep_overdue_open_outages,),
        interceptors=interceptors,
        on_fatal_error=on_fatal_error,
        passthrough_modules=(*ENERGY_PASSTHROUGH_MODULES, *extra_passthrough_modules),
    )


def build_ami_bulk_worker(
    *,
    client: Client,
    mdm_activities: MdmExtractActivities,
    max_concurrent_activities: int = 8,
    graceful_shutdown_timeout_seconds: float = 30.0,
    build_id: str | None = None,
    identity: str | None = None,
    interceptors: Sequence[WorkerInterceptor] = (),
    on_fatal_error: Callable[[BaseException], Awaitable[None]] | None = None,
    extra_activities: Sequence[TemporalActivityFn] = (),
    extra_passthrough_modules: Sequence[str] = (),
) -> Worker:
    """Build Worker Pool 2: High-RAM AMI/Silver delivery isolated on ``ami-bulk``."""
    spec = WorkerPoolSpec(
        task_queue=UtilityTaskQueue.AMI_BULK.value,
        max_concurrent_activities=max_concurrent_activities,
        max_concurrent_workflow_tasks=16,
        graceful_shutdown_timeout_seconds=graceful_shutdown_timeout_seconds,
        build_id=build_id,
        identity=identity,
    )
    return build_temporal_worker(
        client=client,
        pool_spec=spec,
        workflows=(),
        activities=(
            mdm_activities.deliver_silver_slice_to_mdm,
            mdm_activities.deliver_consolidated_batches_to_mdm,
            *extra_activities,
        ),
        interceptors=interceptors,
        on_fatal_error=on_fatal_error,
        passthrough_modules=(*ENERGY_PASSTHROUGH_MODULES, *extra_passthrough_modules),
    )


def build_command_erp_worker(
    *,
    client: Client,
    mdm_activities: MdmExtractActivities | None = None,
    gem_activities: GemCrosswalkActivities | None = None,
    service_order_activities: ServiceOrderSyncActivities | None = None,
    work_order_activities: WorkOrderSyncActivities | None = None,
    meter_asset_activities: MeterAssetSyncActivities | None = None,
    replay_activities: ReplayActivities | None = None,
    master_data_sync_activities: MasterDataSyncActivities | None = None,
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
    """Build Worker Pool 3: Orchestration & explicit ERP sync workflows on ``commands-erp``."""
    has_erp_sync = any(
        (
            service_order_activities is not None,
            work_order_activities is not None,
            meter_asset_activities is not None,
        )
    )
    if has_erp_sync and gem_activities is None and not extra_activities:
        raise ValueError(
            "gem_activities is required when registering ERP sync workflows on commands-erp "
            "(required by energy.check_parent_gem_link)."
        )

    spec = WorkerPoolSpec(
        task_queue=UtilityTaskQueue.COMMANDS_ERP.value,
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
    if master_data_sync_activities is not None:
        workflows.append(MasterDataSyncWorkflow)
        activities.append(master_data_sync_activities.execute_master_data_sync)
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


def build_hes_vendor_worker(
    *,
    client: Client,
    hes_vendor: HesVendor | str,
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
    """Build a dedicated per-HES rate-limited worker (e.g. ``hes-itron`` capped at 10 req/s)."""
    vendor_key = (
        hes_vendor.value if isinstance(hes_vendor, HesVendor) else hes_vendor.strip().lower()
    )
    rate_limit = (
        max_requests_per_second
        if max_requests_per_second is not None
        else DEFAULT_HES_RATE_LIMITS_PER_SEC.get(vendor_key, 25.0)
    )
    spec = WorkerPoolSpec(
        task_queue=hes_task_queue_for(vendor_key),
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
