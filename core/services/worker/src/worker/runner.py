"""Generic worker CLI and lifecycle runner for Temporal workload tiers & Pub/Sub stream bridges.

Invoked via ``python -m worker``:
    python -m worker temporal --tier all [--check-config]
    python -m worker temporal --tier critical
    python -m worker temporal --tier default
    python -m worker temporal --tier batch
    python -m worker temporal --egress <connection_slug> [--max-rps 10]
    python -m worker stream [--trigger <name>] [--topic <topic>] [--consumer-group <group>]
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import math
import os
import secrets
import signal
import socket
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum

import structlog
from temporalio.client import Client
from temporalio.worker import Worker

from config import RuntimeSettings
from observability import ObservabilityContainer, install_process_exception_hooks
from plugins.worker import WorkerSolutionPlugin, load_worker_plugins
from pubsub import (
    BatchConsumerPort,
    BrokerTransportRegistry,
    KafkaBrokerPlugin,
    MessagePublisherPort,
    dlq_topic_for,
)
from temporal import (
    ActivityQueueTarget,
    StreamDispatchMode,
    WorkflowCatalog,
    WorkflowStreamTriggerSpec,
    WorkflowTaskQueue,
    build_batch_worker,
    build_critical_worker,
    build_default_worker,
    build_egress_worker,
    collect_activities_for_tier,
    connect_temporal_client,
    egress_task_queue,
)
from worker.catalog import build_cell_workflow_catalog, default_cell_workflow_catalog
from worker.dependencies import (
    WorkerDependencies,
    build_kafka_security_config,
    build_temporal_connection_config,
    build_worker_dependencies,
    validate_worker_startup_config,
)
from worker.stream_bridge import (
    TemporalStreamBridge,
    build_temporal_async_start_dispatcher,
    build_temporal_client_dispatcher,
    build_temporal_signal_dispatcher,
)

logger = structlog.get_logger(__name__)


_STREAM_ERROR_BACKOFF_INITIAL_SECONDS = 0.25
_STREAM_ERROR_BACKOFF_MAX_SECONDS = 5.0


class WorkerMode(StrEnum):
    """Top-level worker execution mode."""

    TEMPORAL = "temporal"
    STREAM = "stream"


class WorkerTierOption(StrEnum):
    """Supported execution tiers for Temporal workers."""

    ALL = "all"
    CRITICAL = "critical"
    DEFAULT = "default"
    BATCH = "batch"


@dataclass(frozen=True)
class WorkerCliOptions:
    """Validated CLI & environment bootstrap options for any worker container process."""

    mode: WorkerMode = WorkerMode.TEMPORAL
    check_config: bool = False
    tier: WorkerTierOption = WorkerTierOption.DEFAULT
    egress_slug: str | None = None
    max_rps: float | None = None
    stream_trigger: str | None = None
    stream_topic: str | None = None
    stream_consumer_group: str | None = None
    enable_critical_worker: bool = False


def _add_shared_check_config_arg(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--check-config",
        action="store_true",
        help="Validate RuntimeSettings and exit 0 without opening external sockets.",
    )


def parse_worker_cli_args(
    argv: Sequence[str] | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> WorkerCliOptions:
    """Parse ``python -m worker`` CLI flags merged cleanly with environment defaults."""
    env_map = os.environ if environ is None else environ
    parser = argparse.ArgumentParser(prog="python -m worker", add_help=True)
    subparsers = parser.add_subparsers(dest="mode", required=True)

    temporal_p = subparsers.add_parser(
        "temporal", help="Run Temporal tier or egress worker pool(s)."
    )
    _add_shared_check_config_arg(temporal_p)
    temporal_p.add_argument(
        "--tier",
        choices=[t.value for t in WorkerTierOption],
        default=None,
        help="Workload execution tier (all, critical, default, batch); overrides INTEGRENA_WORKER_TIER.",
    )
    temporal_p.add_argument(
        "--egress",
        default=None,
        help="Rate-limited egress worker for a connection slug; overrides INTEGRENA_EGRESS_SLUG.",
    )
    temporal_p.add_argument(
        "--max-rps",
        type=float,
        default=None,
        help="Optional egress activity rate limit (requests/sec); overrides INTEGRENA_EGRESS_MAX_RPS.",
    )

    stream_p = subparsers.add_parser(
        "stream", help="Run generic Pub/Sub bridge(s) for registered @stream_trigger workflows."
    )
    _add_shared_check_config_arg(stream_p)
    stream_p.add_argument(
        "--trigger",
        default=env_map.get("INTEGRENA_STREAM_TRIGGER", "").strip() or None,
        help="Specific @stream_trigger name to run (omit to run all registered triggers).",
    )
    stream_p.add_argument(
        "--topic",
        default=env_map.get("INTEGRENA_STREAM_TOPIC", "").strip() or None,
        help="Optional override for the subscribed stream topic (requires single trigger).",
    )
    stream_p.add_argument(
        "--consumer-group",
        default=env_map.get("INTEGRENA_STREAM_CONSUMER_GROUP", "").strip() or None,
        help="Optional override for the Kafka consumer group ID (requires single trigger).",
    )
    stream_p.add_argument(
        "--enable-critical-worker",
        action="store_true",
        help="Optionally co-host a Temporal critical-tier worker alongside the stream bridge.",
    )

    args = parser.parse_args(list(argv) if argv is not None else None)
    mode = WorkerMode(str(args.mode))

    if mode is WorkerMode.STREAM:
        raw_trigger = args.trigger
        trigger_name = (
            raw_trigger.strip().lower()
            if isinstance(raw_trigger, str) and raw_trigger.strip()
            else None
        )
        topic_override = (
            args.topic.strip() if isinstance(args.topic, str) and args.topic.strip() else None
        )
        group_override = (
            args.consumer_group.strip()
            if isinstance(args.consumer_group, str) and args.consumer_group.strip()
            else None
        )
        return WorkerCliOptions(
            mode=WorkerMode.STREAM,
            check_config=bool(args.check_config),
            stream_trigger=trigger_name,
            stream_topic=topic_override,
            stream_consumer_group=group_override,
            enable_critical_worker=bool(args.enable_critical_worker),
        )

    explicit_tier = args.tier is not None
    explicit_egress = args.egress is not None
    if explicit_tier and explicit_egress:
        raise ValueError("Cannot specify both --tier and --egress on the same worker process.")

    egress_slug: str | None = None
    tier: WorkerTierOption = WorkerTierOption.DEFAULT

    if explicit_tier:
        tier = WorkerTierOption(str(args.tier).strip().lower())
    elif explicit_egress:
        raw_egress = str(args.egress).strip().lower()
        egress_task_queue(raw_egress)
        egress_slug = raw_egress
    else:
        raw_env_tier = env_map.get("INTEGRENA_WORKER_TIER", "").strip().lower()
        raw_env_egress = env_map.get("INTEGRENA_EGRESS_SLUG", "").strip().lower()
        if raw_env_tier and raw_env_egress:
            raise ValueError(
                "Cannot set both INTEGRENA_WORKER_TIER and INTEGRENA_EGRESS_SLUG in the "
                "environment; pass --tier or --egress explicitly or unset one."
            )
        if raw_env_egress:
            egress_task_queue(raw_env_egress)
            egress_slug = raw_env_egress
        elif raw_env_tier:
            tier = WorkerTierOption(raw_env_tier)

    max_rps: float | None = args.max_rps
    if max_rps is None:
        raw_rps = env_map.get("INTEGRENA_EGRESS_MAX_RPS", "").strip()
        if raw_rps:
            max_rps = float(raw_rps)
    if max_rps is not None and (not math.isfinite(max_rps) or max_rps <= 0):
        raise ValueError("max_rps must be a finite number > 0 when specified.")

    return WorkerCliOptions(
        mode=WorkerMode.TEMPORAL,
        check_config=bool(args.check_config),
        tier=tier,
        egress_slug=egress_slug,
        max_rps=max_rps,
    )


def _resolve_temporal_role_name(options: WorkerCliOptions) -> str:
    if options.egress_slug is not None:
        return egress_task_queue(options.egress_slug)
    return f"tier-{options.tier.value}"


def _unique_process_identity(prefix: str) -> str:
    """Build a collision-free Temporal worker/client or Kafka client identity per replica."""
    host = socket.gethostname().strip()[:32] or "worker"
    return f"{prefix}-{host}-{os.getpid()}-{secrets.token_hex(3)}"


def _build_critical_tier_worker(
    *,
    client: Client,
    settings: RuntimeSettings,
    deps: WorkerDependencies,
    identity: str | None = None,
    workflow_catalog: WorkflowCatalog | None = None,
    activity_handlers: Sequence[object] | None = None,
    on_fatal_error: Callable[[BaseException], Awaitable[None]] | None = None,
) -> Worker:
    resolved_handlers = (
        activity_handlers
        if activity_handlers is not None
        else deps.build_critical_activity_handlers(temporal_client=client)
    )
    return build_critical_worker(
        client=client,
        workflow_catalog=workflow_catalog or deps.workflow_catalog,
        activity_handlers=resolved_handlers,
        passthrough_modules=deps.passthrough_modules,
        identity=identity or _unique_process_identity(f"{settings.instance_id}-critical-worker"),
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
) -> tuple[list[Worker], list[str]]:
    workers: list[Worker] = []
    task_queues: list[str] = []
    handlers = deps.all_activity_handlers()
    passthrough_modules = deps.passthrough_modules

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
                passthrough_modules=passthrough_modules,
                max_requests_per_second=rate_limit,
                identity=_unique_process_identity(f"{settings.instance_id}-{queue_name}-worker"),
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
                build_default_worker(
                    client=client,
                    workflow_catalog=workflow_catalog,
                    activity_handlers=handlers,
                    passthrough_modules=passthrough_modules,
                    identity=_unique_process_identity(f"{settings.instance_id}-default-worker"),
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
                build_batch_worker(
                    client=client,
                    workflow_catalog=workflow_catalog,
                    activity_handlers=handlers,
                    passthrough_modules=passthrough_modules,
                    identity=_unique_process_identity(f"{settings.instance_id}-batch-worker"),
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
                build_egress_worker(
                    client=client,
                    connection_slug=slug,
                    activity_handlers=handlers,
                    passthrough_modules=passthrough_modules,
                    max_requests_per_second=deps.egress_rate_limits.get(slug),
                    identity=_unique_process_identity(
                        f"{settings.instance_id}-{queue_name}-worker"
                    ),
                    on_fatal_error=on_fatal_error,
                )
            )
            task_queues.append(queue_name)

    if not workers:
        raise ValueError(
            "No Temporal workflows or activities are registered for any selected tier or egress queue."
        )

    return workers, task_queues


async def run_until_shutdown(
    runner: Callable[[asyncio.Event], Awaitable[None]],
    *,
    role_name: str,
    settings: RuntimeSettings,
) -> None:
    """Run an async worker loop until SIGTERM/SIGINT, logging structured lifecycle events."""
    shutdown_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _request_shutdown(sig_name: str) -> None:
        logger.info(
            "worker_shutdown_signal_received",
            role=role_name,
            instance_id=settings.instance_id,
            env=settings.env.value,
            signal=sig_name,
        )
        shutdown_event.set()

    installed_signals: list[signal.Signals] = []
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, _request_shutdown, sig.name)
            installed_signals.append(sig)

    logger.info(
        "worker_starting",
        role=role_name,
        instance_id=settings.instance_id,
        env=settings.env.value,
        temporal_address=settings.temporal_address,
    )
    try:
        await runner(shutdown_event)
    finally:
        for sig in installed_signals:
            with contextlib.suppress(NotImplementedError):
                loop.remove_signal_handler(sig)
        logger.info(
            "worker_stopped",
            role=role_name,
            instance_id=settings.instance_id,
            env=settings.env.value,
        )


def _resolve_stream_specs(
    options: WorkerCliOptions,
    *,
    workflow_catalog: WorkflowCatalog | None = None,
    enabled_solutions: Sequence[str] | None = None,
) -> tuple[tuple[WorkflowStreamTriggerSpec, str, str], ...]:
    catalog = (
        workflow_catalog
        if workflow_catalog is not None
        else default_cell_workflow_catalog(() if enabled_solutions is None else enabled_solutions)
    )
    if options.stream_trigger is not None:
        spec = catalog.stream_trigger(options.stream_trigger)
        if spec is None:
            registered = (
                ", ".join(item.trigger_name for item in catalog.stream_triggers()) or "none"
            )
            raise ValueError(
                f"Unknown stream trigger '{options.stream_trigger}' (registered: {registered})."
            )
        topic = options.stream_topic or spec.topic
        group_id = options.stream_consumer_group or spec.consumer_group
        return ((spec, topic, group_id),)

    all_triggers = catalog.stream_triggers()
    if not all_triggers:
        raise ValueError("No @stream_trigger workflows are registered in the workflow catalog.")
    if len(all_triggers) > 1 and (
        options.stream_topic is not None or options.stream_consumer_group is not None
    ):
        raise ValueError(
            "--topic and --consumer-group overrides require --trigger when multiple stream "
            "triggers are registered."
        )
    return tuple(
        (
            spec,
            options.stream_topic or spec.topic,
            options.stream_consumer_group or spec.consumer_group,
        )
        for spec in all_triggers
    )


async def run_temporal_worker(settings: RuntimeSettings, options: WorkerCliOptions) -> None:
    """Connect Temporal client and serve the selected workload tier(s) until shutdown."""
    role_name = _resolve_temporal_role_name(options)
    deps = await build_worker_dependencies(settings)
    try:
        client = await connect_temporal_client(
            build_temporal_connection_config(
                settings,
                identity=_unique_process_identity(f"{settings.instance_id}-{role_name}-client"),
            )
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


async def run_stream_consumer_loop(
    consumer: BatchConsumerPort,
    *,
    trigger_name: str,
    topic: str,
    group_id: str,
    shutdown_event: asyncio.Event,
    on_fatal_error: Callable[[BaseException], Awaitable[None]],
    initial_backoff_seconds: float = _STREAM_ERROR_BACKOFF_INITIAL_SECONDS,
    max_backoff_seconds: float = _STREAM_ERROR_BACKOFF_MAX_SECONDS,
) -> None:
    """Continuously drain micro-batches from one started BatchConsumerPort until shutdown."""
    consecutive_errors = 0
    while not shutdown_event.is_set():
        try:
            healthy = await consumer.health_check()
            if not healthy:
                err = RuntimeError(
                    f"Stream consumer for trigger '{trigger_name}' (topic='{topic}') reported unhealthy."
                )
                logger.error(
                    "stream_consumer_unhealthy",
                    trigger_name=trigger_name,
                    topic=topic,
                    group_id=group_id,
                )
                await on_fatal_error(err)
                return

            res = await consumer.consume_once()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # Boundary supervisor guard to prevent silent zombie tasks
            logger.exception(
                "stream_consumer_loop_crashed",
                trigger_name=trigger_name,
                topic=topic,
                group_id=group_id,
                error=str(exc),
            )
            await on_fatal_error(exc)
            return

        if res.is_ok:
            consecutive_errors = 0
            await asyncio.sleep(0)
            continue

        consecutive_errors += 1
        domain_err = res.unwrap_err()
        backoff_s = min(
            max_backoff_seconds,
            initial_backoff_seconds * (2 ** min(consecutive_errors - 1, 6)),
        )
        logger.error(
            "stream_consumer_batch_failed",
            trigger_name=trigger_name,
            topic=topic,
            group_id=group_id,
            error_code=domain_err.code,
            error=domain_err.message,
            consecutive_errors=consecutive_errors,
            retry_backoff_seconds=backoff_s,
        )
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(shutdown_event.wait(), timeout=backoff_s)


async def run_stream_worker(
    settings: RuntimeSettings,
    options: WorkerCliOptions,
    *,
    plugins: Sequence[WorkerSolutionPlugin] | None = None,
    workflow_catalog: WorkflowCatalog | None = None,
) -> None:
    """Run generic Pub/Sub micro-batch bridge(s) for registered ``@stream_trigger`` workflows."""
    resolved_plugins = (
        tuple(plugins) if plugins is not None else load_worker_plugins(settings.enabled_solutions)
    )
    validate_worker_startup_config(settings, plugins=resolved_plugins)
    resolved_catalog = (
        workflow_catalog
        if workflow_catalog is not None
        else build_cell_workflow_catalog(resolved_plugins)
    )
    resolved_specs = _resolve_stream_specs(options, workflow_catalog=resolved_catalog)
    role_name = (
        f"stream-{resolved_specs[0][0].trigger_name}" if len(resolved_specs) == 1 else "stream-all"
    )
    needs_deps = options.enable_critical_worker or any(
        spec.dispatch_mode is not StreamDispatchMode.EXECUTE_SYNC for spec, _, _ in resolved_specs
    )
    deps: WorkerDependencies | None = (
        await build_worker_dependencies(settings, plugins=resolved_plugins) if needs_deps else None
    )
    dlq_publisher: MessagePublisherPort | None = None
    try:
        temporal_client = await connect_temporal_client(
            build_temporal_connection_config(
                settings,
                identity=_unique_process_identity(f"{settings.instance_id}-{role_name}-client"),
            )
        )
        security = build_kafka_security_config(settings)
        dlq_plugin = KafkaBrokerPlugin(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            security=security,
            client_id=_unique_process_identity(f"{settings.instance_id}-{role_name}-dlq"),
        )
        dlq_publisher = dlq_plugin.build_publisher()
        resolvers = deps.build_stream_correlation_resolvers() if deps is not None else {}
        consumer_bindings: list[tuple[WorkflowStreamTriggerSpec, str, str, BatchConsumerPort]] = []
        for spec, topic, group_id in resolved_specs:
            if spec.dispatch_mode is StreamDispatchMode.EXECUTE_SYNC:
                bridge = TemporalStreamBridge(
                    trigger=spec,
                    dispatch_workflow=build_temporal_client_dispatcher(temporal_client, spec),
                )
            elif spec.dispatch_mode is StreamDispatchMode.START_ASYNC:
                if deps is None:
                    raise RuntimeError(
                        "WorkerDependencies must be initialized for START_ASYNC triggers."
                    )
                bridge = TemporalStreamBridge(
                    trigger=spec,
                    start_workflow=build_temporal_async_start_dispatcher(temporal_client, spec),
                    raw_event_repo=deps.raw_event_repo,
                    object_storage=deps.object_storage,
                )
            else:
                if deps is None:
                    raise RuntimeError(
                        "WorkerDependencies must be initialized for SIGNAL_WORKFLOW triggers."
                    )
                resolver = resolvers.get(spec.trigger_name.strip().lower())
                if resolver is None:
                    raise RuntimeError(
                        f"No StreamCorrelationResolverPort registered for SIGNAL_WORKFLOW "
                        f"trigger '{spec.trigger_name}'."
                    )
                bridge = TemporalStreamBridge(
                    trigger=spec,
                    signal_workflow=build_temporal_signal_dispatcher(temporal_client),
                    raw_event_repo=deps.raw_event_repo,
                    object_storage=deps.object_storage,
                    correlation_resolver=resolver,
                )
            source_uri = f"kafka://{topic}"
            dlq_uri = f"kafka://{dlq_topic_for(topic)}"
            trigger_registry = BrokerTransportRegistry(
                (
                    KafkaBrokerPlugin(
                        bootstrap_servers=settings.kafka_bootstrap_servers,
                        security=security,
                        client_id=_unique_process_identity(
                            f"{settings.instance_id}-stream-{spec.trigger_name}"
                        ),
                    ),
                )
            )
            plugin_res = trigger_registry.resolve_plugin(source_uri)
            if plugin_res.is_err:
                err = plugin_res.unwrap_err()
                logger.error(
                    "stream_worker_broker_resolve_failed",
                    source_uri=source_uri,
                    error_code=err.code,
                    error=err.message,
                )
                raise ValueError(f"Unable to resolve broker for '{source_uri}': {err.message}")
            plugin, _ = plugin_res.unwrap()
            consumer = plugin.build_consumer(
                source_uri=source_uri,
                group_id=group_id,
                handler=bridge.handle_batch,
                dlq_publisher=dlq_publisher,
                dlq_destination_uri=dlq_uri,
                max_batch_size=spec.max_batch_size,
                max_batch_wait_ms=spec.max_batch_wait_ms,
            )
            consumer_bindings.append((spec, topic, group_id, consumer))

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

            async with contextlib.AsyncExitStack() as stack:
                if options.enable_critical_worker and deps is not None:
                    critical_worker = _build_critical_tier_worker(
                        client=temporal_client,
                        settings=settings,
                        deps=deps,
                        identity=_unique_process_identity(
                            f"{settings.instance_id}-{role_name}-critical-worker"
                        ),
                        on_fatal_error=_on_fatal_error,
                    )
                    await stack.enter_async_context(critical_worker)

                if dlq_publisher is not None:
                    await dlq_publisher.start()
                    stack.push_async_callback(dlq_publisher.close)

                loop_tasks: list[asyncio.Task[None]] = []
                try:
                    for spec, topic, group_id, consumer in consumer_bindings:
                        await consumer.start()
                        stack.push_async_callback(consumer.stop)
                        loop_tasks.append(
                            asyncio.create_task(
                                run_stream_consumer_loop(
                                    consumer,
                                    trigger_name=spec.trigger_name,
                                    topic=topic,
                                    group_id=group_id,
                                    shutdown_event=shutdown_event,
                                    on_fatal_error=_on_fatal_error,
                                ),
                                name=f"stream-consumer:{spec.trigger_name}",
                            )
                        )
                    logger.info(
                        "stream_consumers_started",
                        role=role_name,
                        instance_id=settings.instance_id,
                        triggers=[spec.trigger_name for spec, _, _, _ in consumer_bindings],
                        topics=[topic for _, topic, _, _ in consumer_bindings],
                        consumer_groups=[group_id for _, _, group_id, _ in consumer_bindings],
                    )
                    await shutdown_event.wait()
                finally:
                    shutdown_event.set()
                    if loop_tasks:
                        await asyncio.gather(*loop_tasks, return_exceptions=True)

        await run_until_shutdown(_serve, role_name=role_name, settings=settings)
        if fatal_errors:
            raise fatal_errors[0]
    finally:
        if deps is not None:
            await deps.aclose()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for ``python -m worker``."""
    options = parse_worker_cli_args(argv)
    settings = RuntimeSettings.from_env()
    _obs = ObservabilityContainer.from_env(service_name=f"integrena-worker-{options.mode.value}")
    install_process_exception_hooks()
    if options.mode is WorkerMode.STREAM:
        resolved_plugins = load_worker_plugins(settings.enabled_solutions)
        workflow_catalog = build_cell_workflow_catalog(resolved_plugins)
        resolved_specs = _resolve_stream_specs(options, workflow_catalog=workflow_catalog)
        role_name = (
            f"stream-{resolved_specs[0][0].trigger_name}"
            if len(resolved_specs) == 1
            else "stream-all"
        )
        if options.check_config:
            validate_worker_startup_config(settings, plugins=resolved_plugins)
            security = build_kafka_security_config(settings)
            logger.info(
                "worker_config_validated",
                role=role_name,
                triggers=[spec.trigger_name for spec, _, _ in resolved_specs],
                workflow_types=[spec.workflow_type_name for spec, _, _ in resolved_specs],
                kafka_topics=[topic for _, topic, _ in resolved_specs],
                consumer_groups=[group_id for _, _, group_id in resolved_specs],
                instance_id=settings.instance_id,
                env=settings.env.value,
                kafka_protocol=security.protocol.value,
                critical_worker_enabled=options.enable_critical_worker,
            )
            return 0
        asyncio.run(
            run_stream_worker(
                settings,
                options,
                plugins=resolved_plugins,
                workflow_catalog=workflow_catalog,
            )
        )
        return 0

    role_name = _resolve_temporal_role_name(options)
    if options.check_config:
        resolved_plugins = load_worker_plugins(settings.enabled_solutions)
        validate_worker_startup_config(settings, plugins=resolved_plugins)
        workflow_catalog = build_cell_workflow_catalog(resolved_plugins)
        if options.egress_slug is not None:
            if not resolved_plugins:
                raise ValueError(
                    f"Egress worker '{options.egress_slug}' has no enabled solution plugins "
                    "providing outbound egress activities."
                )
        elif options.tier in (WorkerTierOption.CRITICAL, WorkerTierOption.BATCH):
            target_queue = WorkflowTaskQueue(options.tier.value)
            if not workflow_catalog.workflows_for_tier(target_queue) and not resolved_plugins:
                raise ValueError(
                    f"Temporal tier '{options.tier.value}' has no registered workflows or "
                    "solution plugins enabled."
                )
        logger.info(
            "worker_config_validated",
            role=role_name,
            tier=options.tier.value,
            egress_slug=options.egress_slug,
            max_rps=options.max_rps,
            instance_id=settings.instance_id,
            env=settings.env.value,
            temporal_address=settings.temporal_address,
        )
        return 0
    asyncio.run(run_temporal_worker(settings, options))
    return 0
