"""Pub/Sub stream trigger consumer loop and Temporal bridge execution runner."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable, Sequence

import structlog

from config import RuntimeSettings, TenancyMode
from pubsub import (
    BatchConsumerPort,
    BrokerTransportRegistry,
    KafkaBrokerPlugin,
    MessagePublisherPort,
    dlq_topic_for,
)
from runtime import ModuleManifest, StreamTriggerSpec, load_module_manifests
from runtime.worker import WorkerModuleSpec, WorkerTenancyBundle, resolve_worker_modules
from security import scrub_string_value
from temporal import StreamDispatchMode, WorkflowCatalog, connect_temporal_client
from worker._identity import unique_runtime_identity
from worker._shutdown import run_until_shutdown
from worker.catalog import build_cell_stream_triggers, build_cell_workflow_catalog
from worker.cli import WorkerCliOptions
from worker.container import _close_resources_safely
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
from worker.stream_specs import resolve_stream_specs as _resolve_stream_specs
from worker.stream_tenancy import build_standalone_stream_tenancy_bundle
from worker.temporal_runner import _build_critical_tier_worker

logger = structlog.get_logger(__name__)

_STREAM_ERROR_BACKOFF_INITIAL_SECONDS = 0.25
_STREAM_ERROR_BACKOFF_MAX_SECONDS = 5.0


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
                error=scrub_string_value(str(exc)),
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
    manifests: Sequence[ModuleManifest] | None = None,
    worker_modules: Sequence[WorkerModuleSpec] | None = None,
    workflow_catalog: WorkflowCatalog | None = None,
) -> None:
    """Run generic Pub/Sub micro-batch bridge(s) for declarative ``ModuleManifest.stream_triggers``."""
    resolved_manifests = (
        tuple(manifests)
        if manifests is not None
        else load_module_manifests(settings.enabled_modules)
    )
    resolved_modules = (
        tuple(worker_modules)
        if worker_modules is not None
        else resolve_worker_modules(resolved_manifests)
    )
    validate_worker_startup_config(settings, worker_modules=resolved_modules)
    resolved_catalog = (
        workflow_catalog
        if workflow_catalog is not None
        else build_cell_workflow_catalog(resolved_modules)
    )
    triggers_map = build_cell_stream_triggers(resolved_manifests, resolved_catalog)
    resolved_specs = _resolve_stream_specs(options, stream_triggers=triggers_map)
    role_name = (
        f"stream-{resolved_specs[0][0].trigger_name}" if len(resolved_specs) == 1 else "stream-all"
    )
    needs_deps = options.enable_critical_worker or any(
        spec.dispatch_mode is not StreamDispatchMode.EXECUTE_SYNC for spec, _, _ in resolved_specs
    )
    deps: WorkerDependencies | None = (
        await build_worker_dependencies(
            settings,
            manifests=resolved_manifests,
            worker_modules=resolved_modules,
        )
        if needs_deps
        else None
    )
    standalone_tenancy: WorkerTenancyBundle | None = None
    tenancy_bundle: WorkerTenancyBundle | None = deps.tenancy_bundle if deps is not None else None
    if tenancy_bundle is None and settings.tenancy_mode is TenancyMode.MULTI_TENANT:
        standalone_tenancy = build_standalone_stream_tenancy_bundle(settings)
        tenancy_bundle = standalone_tenancy
    dlq_publisher: MessagePublisherPort | None = None
    try:
        temporal_client = await connect_temporal_client(
            build_temporal_connection_config(
                settings,
                identity=unique_runtime_identity(f"{settings.instance_id}-{role_name}-client"),
            ),
            interceptors=(
                tenancy_bundle.temporal_client_interceptors if tenancy_bundle is not None else ()
            ),
        )
        security = build_kafka_security_config(settings)
        dlq_plugin = KafkaBrokerPlugin(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            security=security,
            client_id=unique_runtime_identity(f"{settings.instance_id}-{role_name}-dlq"),
        )
        dlq_publisher = dlq_plugin.build_publisher()
        resolvers = deps.build_stream_correlation_resolvers() if deps is not None else {}
        workflow_scope = tenancy_bundle.workflow_scope if tenancy_bundle is not None else None
        bound_tenant_scope = (
            tenancy_bundle.bound_tenant_scope if tenancy_bundle is not None else None
        )
        consumer_bindings: list[tuple[StreamTriggerSpec, str, str, BatchConsumerPort]] = []
        for spec, topic, group_id in resolved_specs:
            if spec.dispatch_mode is StreamDispatchMode.EXECUTE_SYNC:
                bridge = TemporalStreamBridge(
                    trigger=spec,
                    dispatch_workflow=build_temporal_client_dispatcher(
                        temporal_client,
                        spec,
                        workflow_scope=workflow_scope,
                    ),
                    bound_tenant_scope=bound_tenant_scope,
                    workflow_scope=workflow_scope,
                )
            elif spec.dispatch_mode is StreamDispatchMode.START_ASYNC:
                if deps is None:
                    raise RuntimeError(
                        "WorkerDependencies must be initialized for START_ASYNC triggers."
                    )
                bridge = TemporalStreamBridge(
                    trigger=spec,
                    start_workflow=build_temporal_async_start_dispatcher(
                        temporal_client,
                        spec,
                        workflow_scope=workflow_scope,
                    ),
                    raw_event_repo=deps.raw_event_repo,
                    object_storage=deps.object_storage,
                    bound_tenant_scope=bound_tenant_scope,
                    workflow_scope=workflow_scope,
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
                    bound_tenant_scope=bound_tenant_scope,
                    workflow_scope=workflow_scope,
                )
            source_uri = f"kafka://{topic}"
            dlq_uri = f"kafka://{dlq_topic_for(topic)}"
            trigger_registry = BrokerTransportRegistry(
                (
                    KafkaBrokerPlugin(
                        bootstrap_servers=settings.kafka_bootstrap_servers,
                        security=security,
                        client_id=unique_runtime_identity(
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
                        identity=unique_runtime_identity(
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
        elif standalone_tenancy is not None:
            await _close_resources_safely(list(reversed(standalone_tenancy.closers)))


__all__ = [
    "_resolve_stream_specs",
    "run_stream_consumer_loop",
    "run_stream_worker",
]
