"""Unified runnable entrypoint for Energy Temporal workload-tier and egress workers.

Invoked by ``Dockerfile.runtime`` (``ENTRYPOINT ["python", "-m"]``) or locally via ``pnpm dev`` (or ``pnpm --filter @integrena/worker dev``):
    python -m energy.workers --tier all [--check-config]
    python -m energy.workers --tier critical [--oms-endpoint-url <url>]
    python -m energy.workers --tier default
    python -m energy.workers --tier batch
    python -m energy.workers --egress <connection_slug> [--max-rps 10]
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Sequence

import structlog
from temporalio.client import Client
from temporalio.worker import Worker

from config import CellEnvironment, CellSettings
from connectors.enterprise import OmsHttpPublisher
from energy.activities import StormEscalationActivities
from energy.workers.pools import (
    build_batch_worker,
    build_critical_worker,
    build_default_worker,
    build_egress_worker,
    default_cell_workflow_catalog,
)
from energy.workers.runtime import (
    DEFAULT_LOCAL_OMS_ENDPOINT,
    WorkerCliOptions,
    WorkerDependencies,
    WorkerTierOption,
    build_temporal_connection_config,
    build_worker_dependencies,
    parse_worker_cli_args,
    run_until_shutdown,
    validate_worker_startup_config,
)
from notification import TemporalNotificationDispatchTrigger
from seedwork import DomainError, Result
from temporal import WorkflowTaskQueue, connect_temporal_client, egress_task_queue

logger = structlog.get_logger(__name__)


def _resolve_oms_endpoint_url(
    settings: CellSettings,
    options: WorkerCliOptions,
) -> str:
    if options.oms_endpoint_url is not None:
        return options.oms_endpoint_url
    if settings.env is CellEnvironment.LOCAL:
        return DEFAULT_LOCAL_OMS_ENDPOINT
    raise ValueError(
        "INTEGRENA_OMS_ENDPOINT_URL (or --oms-endpoint-url) is required for non-local "
        "critical-tier worker execution."
    )


def _resolve_role_name(options: WorkerCliOptions) -> str:
    if options.egress_slug is not None:
        return egress_task_queue(options.egress_slug)
    return f"tier-{options.tier.value}"


def _build_workers_for_options(
    *,
    client: Client,
    settings: CellSettings,
    options: WorkerCliOptions,
    deps: WorkerDependencies,
) -> tuple[list[Worker], list[str]]:
    workers: list[Worker] = []
    task_queues: list[str] = []
    handlers = deps.all_activity_handlers()

    if options.egress_slug is not None:
        slug = options.egress_slug
        queue_name = egress_task_queue(slug)
        rate_limit = (
            options.max_rps if options.max_rps is not None else deps.egress_rate_limits.get(slug)
        )
        workers.append(
            build_egress_worker(
                client=client,
                connection_slug=slug,
                activity_handlers=handlers,
                max_requests_per_second=rate_limit,
                identity=f"{settings.utility_id}-{queue_name}-worker",
            )
        )
        task_queues.append(queue_name)
        return workers, task_queues

    workflow_catalog = default_cell_workflow_catalog()

    if options.tier in (WorkerTierOption.CRITICAL, WorkerTierOption.ALL):
        oms_url = _resolve_oms_endpoint_url(settings, options)
        oms_publisher = OmsHttpPublisher(
            endpoint_url=oms_url,
            http_client=deps.http_client,
            delivery_executor=deps.delivery_executor,
        )

        async def _resolve_client() -> Result[Client, DomainError]:
            return Result.ok(client)

        notification_trigger = TemporalNotificationDispatchTrigger(
            client_resolver=_resolve_client,
        )
        escalation_activities = StormEscalationActivities(
            outage_repo=deps.outage_repo,
            oms_publisher=oms_publisher,
            notification_trigger=notification_trigger,
        )
        workers.append(
            build_critical_worker(
                client=client,
                activity_handlers=(*handlers, escalation_activities),
                workflow_catalog=workflow_catalog,
                identity=f"{settings.utility_id}-critical-worker",
            )
        )
        task_queues.append(WorkflowTaskQueue.CRITICAL.value)

    if options.tier in (WorkerTierOption.DEFAULT, WorkerTierOption.ALL):
        workers.append(
            build_default_worker(
                client=client,
                activity_handlers=handlers,
                workflow_catalog=workflow_catalog,
                identity=f"{settings.utility_id}-default-worker",
            )
        )
        task_queues.append(WorkflowTaskQueue.DEFAULT.value)

    if options.tier in (WorkerTierOption.BATCH, WorkerTierOption.ALL):
        workers.append(
            build_batch_worker(
                client=client,
                activity_handlers=handlers,
                workflow_catalog=workflow_catalog,
                identity=f"{settings.utility_id}-batch-worker",
            )
        )
        task_queues.append(WorkflowTaskQueue.BATCH.value)

    if options.tier is WorkerTierOption.ALL:
        for slug in deps.hes_registry.registered_vendors:
            queue_name = egress_task_queue(slug)
            workers.append(
                build_egress_worker(
                    client=client,
                    connection_slug=slug,
                    activity_handlers=handlers,
                    max_requests_per_second=deps.egress_rate_limits.get(slug),
                    identity=f"{settings.utility_id}-{queue_name}-worker",
                )
            )
            task_queues.append(queue_name)

    return workers, task_queues


async def run_worker(settings: CellSettings, options: WorkerCliOptions) -> None:
    """Connect Temporal client and serve the selected workload tier(s) until SIGTERM/SIGINT."""
    role_name = _resolve_role_name(options)
    if options.egress_slug is None and options.tier in (
        WorkerTierOption.CRITICAL,
        WorkerTierOption.ALL,
    ):
        # Validate OMS endpoint configuration BEFORE allocating DB/HTTP/Temporal connections.
        _resolve_oms_endpoint_url(settings, options)

    deps = build_worker_dependencies(settings)
    try:
        client = await connect_temporal_client(
            build_temporal_connection_config(
                settings,
                identity=f"{settings.utility_id}-{role_name}-client",
            )
        )
        workers, task_queues = _build_workers_for_options(
            client=client,
            settings=settings,
            options=options,
            deps=deps,
        )
        logger.info(
            "worker_task_queues_registered",
            role=role_name,
            utility_id=settings.utility_id,
            task_queues=task_queues,
        )

        async def _serve(shutdown_event: asyncio.Event) -> None:
            async with contextlib.AsyncExitStack() as stack:
                for worker in workers:
                    await stack.enter_async_context(worker)
                await shutdown_event.wait()

        await run_until_shutdown(_serve, role_name=role_name, settings=settings)
    finally:
        await deps.aclose()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for ``python -m energy.workers``."""
    options = parse_worker_cli_args(argv)
    settings = CellSettings.from_env()
    role_name = _resolve_role_name(options)
    if options.check_config:
        validate_worker_startup_config(settings)
        if options.egress_slug is None and options.tier in (
            WorkerTierOption.CRITICAL,
            WorkerTierOption.ALL,
        ):
            _resolve_oms_endpoint_url(settings, options)
        logger.info(
            "worker_config_validated",
            role=role_name,
            tier=options.tier.value,
            egress_slug=options.egress_slug,
            max_rps=options.max_rps,
            utility_id=settings.utility_id,
            env=settings.env.value,
            temporal_address=settings.temporal_address,
        )
        return 0
    asyncio.run(run_worker(settings, options))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
