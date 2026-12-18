"""Temporal worker tier & egress pool assembly and shutdown lifecycle supervision."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Protocol

import structlog
from temporalio.client import Client
from temporalio.worker import Interceptor as WorkerInterceptor
from temporalio.worker import Worker

from config import RuntimeSettings
from temporal import (
    ActivityQueueTarget,
    WorkflowCatalog,
    WorkflowTaskQueue,
    build_batch_worker,
    build_critical_worker,
    build_default_worker,
    build_egress_worker,
    collect_activities_for_tier,
    connect_temporal_client,
    egress_task_queue,
)
from worker._identity import unique_runtime_identity
from worker._shutdown import run_until_shutdown
from worker.cli import WorkerCliOptions, WorkerTierOption
from worker.dependencies import (
    WorkerDependencies,
    build_temporal_connection_config,
    build_worker_dependencies,
)

logger = structlog.get_logger(__name__)


class TierWorkerBuilderPort(Protocol):
    """Protocol for building a single-tier Temporal worker."""

    def __call__(
        self,
        *,
        client: Client,
        workflow_catalog: WorkflowCatalog,
        activity_handlers: Sequence[object],
        passthrough_modules: Sequence[str] = ...,
        identity: str | None = ...,
        interceptors: Sequence[WorkerInterceptor] = ...,
        on_fatal_error: Callable[[BaseException], Awaitable[None]] | None = ...,
    ) -> Worker: ...


class EgressWorkerBuilderPort(Protocol):
    """Protocol for building a rate-limited per-connection egress Temporal worker."""

    def __call__(
        self,
        *,
        client: Client,
        connection_slug: str,
        activity_handlers: Sequence[object],
        passthrough_modules: Sequence[str] = ...,
        max_requests_per_second: float | None = ...,
        identity: str | None = ...,
        interceptors: Sequence[WorkerInterceptor] = ...,
        on_fatal_error: Callable[[BaseException], Awaitable[None]] | None = ...,
    ) -> Worker: ...


@dataclass(frozen=True)
class TemporalWorkerFactories:
    """Dependency-injected Temporal worker constructor callables for testability without patching."""

    critical: TierWorkerBuilderPort = build_critical_worker
    default: TierWorkerBuilderPort = build_default_worker
    batch: TierWorkerBuilderPort = build_batch_worker
    egress: EgressWorkerBuilderPort = build_egress_worker


_DEFAULT_WORKER_FACTORIES = TemporalWorkerFactories()


def _resolve_temporal_role_name(options: WorkerCliOptions) -> str:
    if options.egress_slug is not None:
        return egress_task_queue(options.egress_slug)
    return f"tier-{options.tier.value}"


def _build_critical_tier_worker(
    *,
    client: Client,
    settings: RuntimeSettings,
    deps: WorkerDependencies,
    identity: str | None = None,
    workflow_catalog: WorkflowCatalog | None = None,
    activity_handlers: Sequence[object] | None = None,
    on_fatal_error: Callable[[BaseException], Awaitable[None]] | None = None,
    factories: TemporalWorkerFactories = _DEFAULT_WORKER_FACTORIES,
) -> Worker:
    resolved_handlers = (
        activity_handlers
        if activity_handlers is not None
        else deps.build_critical_activity_handlers(temporal_client=client)
    )
    return factories.critical(
        client=client,
        workflow_catalog=workflow_catalog or deps.workflow_catalog,
        activity_handlers=resolved_handlers,
        passthrough_modules=deps.passthrough_modules,
        identity=identity or unique_runtime_identity(f"{settings.instance_id}-critical-worker"),
        interceptors=deps.temporal_worker_interceptors,
        on_fatal_error=on_fatal_error,
    )


def _build_temporal_workers(
    *,
    client: Client,
    settings: RuntimeSettings,
    options: WorkerCliOptions,
    deps: WorkerDependencies,
    on_fatal_error: Callable[[BaseException], Awaitable[None]] | None = None,
    extra_egress_slugs: Sequence[str] = (),
    factories: TemporalWorkerFactories = _DEFAULT_WORKER_FACTORIES,
) -> tuple[list[Worker], list[str]]:
    workers: list[Worker] = []
    task_queues: list[str] = []
    handlers = deps.all_activity_handlers()
    passthrough_modules = deps.passthrough_modules
    worker_interceptors = deps.temporal_worker_interceptors

    if options.egress_slug is not None:
        slug = options.egress_slug
        queue_name = egress_task_queue(slug)
        rate_limit = (
            options.max_rps if options.max_rps is not None else deps.egress_rate_limits.get(slug)
        )
        workers.append(
            factories.egress(
                client=client,
                connection_slug=slug,
                activity_handlers=handlers,
                passthrough_modules=passthrough_modules,
                max_requests_per_second=rate_limit,
                identity=unique_runtime_identity(f"{settings.instance_id}-{queue_name}-worker"),
                interceptors=worker_interceptors,
                on_fatal_error=on_fatal_error,
            )
        )
        task_queues.append(queue_name)
        return workers, task_queues

    workflow_catalog = deps.workflow_catalog

    def _tier_is_empty(tier: WorkflowTaskQueue, tier_handlers: Sequence[object]) -> bool:
        return not workflow_catalog.workflows_for_tier(tier) and not collect_activities_for_tier(
            tier_handlers, ActivityQueueTarget(tier.value)
        )

    if options.tier in (WorkerTierOption.CRITICAL, WorkerTierOption.ALL):
        critical_handlers = deps.build_critical_activity_handlers(temporal_client=client)
        if options.tier is WorkerTierOption.ALL and _tier_is_empty(
            WorkflowTaskQueue.CRITICAL, critical_handlers
        ):
            logger.info("worker_tier_skipped_empty", tier=WorkflowTaskQueue.CRITICAL.value)
        else:
            workers.append(
                _build_critical_tier_worker(
                    client=client,
                    settings=settings,
                    deps=deps,
                    workflow_catalog=workflow_catalog,
                    activity_handlers=critical_handlers,
                    on_fatal_error=on_fatal_error,
                    factories=factories,
                )
            )
            task_queues.append(WorkflowTaskQueue.CRITICAL.value)

    if options.tier in (WorkerTierOption.DEFAULT, WorkerTierOption.ALL):
        if options.tier is WorkerTierOption.ALL and _tier_is_empty(
            WorkflowTaskQueue.DEFAULT, handlers
        ):
            logger.info("worker_tier_skipped_empty", tier=WorkflowTaskQueue.DEFAULT.value)
        else:
            workers.append(
                factories.default(
                    client=client,
                    workflow_catalog=workflow_catalog,
                    activity_handlers=handlers,
                    passthrough_modules=passthrough_modules,
                    identity=unique_runtime_identity(f"{settings.instance_id}-default-worker"),
                    interceptors=worker_interceptors,
                    on_fatal_error=on_fatal_error,
                )
            )
            task_queues.append(WorkflowTaskQueue.DEFAULT.value)

    if options.tier in (WorkerTierOption.BATCH, WorkerTierOption.ALL):
        if options.tier is WorkerTierOption.ALL and _tier_is_empty(
            WorkflowTaskQueue.BATCH, handlers
        ):
            logger.info("worker_tier_skipped_empty", tier=WorkflowTaskQueue.BATCH.value)
        else:
            workers.append(
                factories.batch(
                    client=client,
                    workflow_catalog=workflow_catalog,
                    activity_handlers=handlers,
                    passthrough_modules=passthrough_modules,
                    identity=unique_runtime_identity(f"{settings.instance_id}-batch-worker"),
                    interceptors=worker_interceptors,
                    on_fatal_error=on_fatal_error,
                )
            )
            task_queues.append(WorkflowTaskQueue.BATCH.value)

    if options.tier is WorkerTierOption.ALL:
        egress_slugs = sorted(
            {
                *deps.static_egress_slugs,
                *(s.strip().lower() for s in extra_egress_slugs if s.strip()),
            }
        )
        for slug in egress_slugs:
            queue_name = egress_task_queue(slug)
            workers.append(
                factories.egress(
                    client=client,
                    connection_slug=slug,
                    activity_handlers=handlers,
                    passthrough_modules=passthrough_modules,
                    max_requests_per_second=deps.egress_rate_limits.get(slug),
                    identity=unique_runtime_identity(f"{settings.instance_id}-{queue_name}-worker"),
                    interceptors=worker_interceptors,
                    on_fatal_error=on_fatal_error,
                )
            )
            task_queues.append(queue_name)

    if not workers:
        raise ValueError(
            "No Temporal workflows or activities are registered for any selected tier or egress queue."
        )

    return workers, task_queues


async def run_temporal_worker(settings: RuntimeSettings, options: WorkerCliOptions) -> None:
    """Connect Temporal client and serve the selected workload tier(s) until shutdown."""
    role_name = _resolve_temporal_role_name(options)
    deps = await build_worker_dependencies(settings)
    try:
        client = await connect_temporal_client(
            build_temporal_connection_config(
                settings,
                identity=unique_runtime_identity(f"{settings.instance_id}-{role_name}-client"),
            ),
            interceptors=deps.temporal_client_interceptors,
        )
        fatal_errors: list[BaseException] = []

        async def _serve(shutdown_event: asyncio.Event) -> None:
            async def _on_fatal_error(exc: BaseException) -> None:
                fatal_errors.append(exc)
                logger.error(
                    "worker_fatal_error",
                    role=role_name,
                    instance_id=settings.instance_id,
                    error=str(exc),
                )
                shutdown_event.set()

            extra_egress_slugs: Sequence[str] = (
                await deps.discover_egress_slugs() if options.tier is WorkerTierOption.ALL else ()
            )

            workers, task_queues = _build_temporal_workers(
                client=client,
                settings=settings,
                options=options,
                deps=deps,
                on_fatal_error=_on_fatal_error,
                extra_egress_slugs=extra_egress_slugs,
            )
            logger.info(
                "worker_task_queues_registered",
                role=role_name,
                instance_id=settings.instance_id,
                task_queues=task_queues,
            )
            async with contextlib.AsyncExitStack() as stack:
                for worker in workers:
                    await stack.enter_async_context(worker)
                await shutdown_event.wait()

        await run_until_shutdown(_serve, role_name=role_name, settings=settings)
        if fatal_errors:
            raise fatal_errors[0]
    finally:
        await deps.aclose()


__all__ = [
    "TemporalWorkerFactories",
    "_build_critical_tier_worker",
    "_build_temporal_workers",
    "_resolve_temporal_role_name",
    "run_temporal_worker",
    "run_until_shutdown",
]
