"""Generic worker CLI and lifecycle runner for Temporal workload tiers & Pub/Sub stream bridges.

Invoked via ``python -m worker``:
    python -m worker temporal --tier all [--check-config]
    python -m worker temporal --tier critical [--oms-endpoint-url <url>]
    python -m worker temporal --tier default
    python -m worker temporal --tier batch
    python -m worker temporal --egress <connection_slug> [--max-rps 10]
    python -m worker stream --trigger outage_telemetry [--topic <topic>] [--consumer-group <group>]
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import math
import os
import signal
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum

import structlog
from temporalio.client import Client
from temporalio.worker import Worker

from config import CellEnvironment, CellSettings
from connectors.enterprise import OmsHttpPublisher
from energy.activities import OutageBatchActivities, OutageEscalationActivities
from energy.contracts import OUTAGE_TELEMETRY_TRIGGER_NAME
from notification import TemporalNotificationDispatchTrigger
from observability import ObservabilityContainer, install_process_exception_hooks
from pubsub import (
    BrokerTransportRegistry,
    KafkaBrokerPlugin,
    KafkaSaslMechanism,
    KafkaSecurityConfig,
    KafkaSecurityProtocol,
    MessagePublisherPort,
    dlq_topic_for,
)
from seedwork import DomainError, Result
from temporal import (
    WorkflowCatalog,
    WorkflowStreamTriggerSpec,
    WorkflowTaskQueue,
    build_batch_worker,
    build_critical_worker,
    build_default_worker,
    build_egress_worker,
    connect_temporal_client,
    egress_task_queue,
)
from worker.catalog import (
    CELL_PASSTHROUGH_MODULES,
    default_cell_workflow_catalog,
)
from worker.dependencies import (
    DEFAULT_LOCAL_OMS_ENDPOINT,
    WorkerDependencies,
    build_temporal_connection_config,
    build_worker_dependencies,
    validate_worker_startup_config,
)
from worker.stream_bridge import TemporalStreamBridge, build_temporal_client_dispatcher

logger = structlog.get_logger(__name__)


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
    oms_endpoint_url: str | None = None
    enable_critical_worker: bool = True


def _add_shared_oms_args(parser: argparse.ArgumentParser, env_map: Mapping[str, str]) -> None:
    parser.add_argument(
        "--check-config",
        action="store_true",
        help="Validate CellSettings and exit 0 without opening external sockets.",
    )
    parser.add_argument(
        "--oms-endpoint-url",
        default=env_map.get("INTEGRENA_OMS_ENDPOINT_URL", "").strip() or None,
        help="Target utility OMS HTTP endpoint URL for outage alerts and escalations.",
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
    _add_shared_oms_args(temporal_p, env_map)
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
        "stream", help="Run a generic Pub/Sub bridge for a @stream_trigger Temporal workflow."
    )
    _add_shared_oms_args(stream_p, env_map)
    stream_p.add_argument(
        "--trigger",
        default=env_map.get("INTEGRENA_STREAM_TRIGGER", "").strip()
        or OUTAGE_TELEMETRY_TRIGGER_NAME,
        help="Registered @stream_trigger name (e.g., outage_telemetry).",
    )
    stream_p.add_argument(
        "--topic",
        default=env_map.get("INTEGRENA_STREAM_TOPIC", "").strip() or None,
        help="Optional override for the subscribed stream topic.",
    )
    stream_p.add_argument(
        "--consumer-group",
        default=env_map.get("INTEGRENA_STREAM_CONSUMER_GROUP", "").strip() or None,
        help="Optional override for the Kafka consumer group ID.",
    )
    stream_p.add_argument(
        "--disable-critical-worker",
        action="store_true",
        help="Disable the co-hosted Temporal critical-tier worker alongside the stream consumer.",
    )

    args = parser.parse_args(list(argv) if argv is not None else None)
    mode = WorkerMode(str(args.mode))
    oms_url = (
        args.oms_endpoint_url.strip()
        if isinstance(args.oms_endpoint_url, str) and args.oms_endpoint_url.strip()
        else None
    )

    if mode is WorkerMode.STREAM:
        trigger_name = str(args.trigger).strip().lower()
        if not trigger_name:
            raise ValueError("--trigger must be a non-empty @stream_trigger name.")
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
            oms_endpoint_url=oms_url,
            enable_critical_worker=not bool(args.disable_critical_worker),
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
        oms_endpoint_url=oms_url,
    )


def _resolve_oms_endpoint_url(settings: CellSettings, options: WorkerCliOptions) -> str:
    if options.oms_endpoint_url is not None:
        return options.oms_endpoint_url
    if settings.env is CellEnvironment.LOCAL:
        return DEFAULT_LOCAL_OMS_ENDPOINT
    raise ValueError(
        "INTEGRENA_OMS_ENDPOINT_URL (or --oms-endpoint-url) is required for non-local "
        "critical/outage worker execution."
    )


def _resolve_temporal_role_name(options: WorkerCliOptions) -> str:
    if options.egress_slug is not None:
        return egress_task_queue(options.egress_slug)
    return f"tier-{options.tier.value}"


def _opt_env(env_map: Mapping[str, str], key: str) -> str | None:
    raw = env_map.get(key, "").strip()
    return raw or None


def build_kafka_security_config(
    settings: CellSettings,
    *,
    environ: Mapping[str, str] | None = None,
) -> KafkaSecurityConfig:
    """Build validated Kafka TLS/mTLS + SASL config from environment variables."""
    env_map = os.environ if environ is None else environ
    default_proto = (
        KafkaSecurityProtocol.PLAINTEXT.value
        if settings.env is CellEnvironment.LOCAL
        else KafkaSecurityProtocol.SSL.value
    )
    raw_proto = env_map.get("INTEGRENA_KAFKA_SECURITY_PROTOCOL", default_proto).strip().upper()
    protocol = KafkaSecurityProtocol(raw_proto or default_proto)

    raw_mech = _opt_env(env_map, "INTEGRENA_KAFKA_SASL_MECHANISM")
    sasl_mechanism = KafkaSaslMechanism(raw_mech.upper()) if raw_mech is not None else None

    return KafkaSecurityConfig(
        protocol=protocol,
        sasl_mechanism=sasl_mechanism,
        sasl_username=_opt_env(env_map, "INTEGRENA_KAFKA_SASL_USERNAME"),
        sasl_password=_opt_env(env_map, "INTEGRENA_KAFKA_SASL_PASSWORD"),
        ca_file=_opt_env(env_map, "INTEGRENA_KAFKA_CA_FILE"),
        cert_file=_opt_env(env_map, "INTEGRENA_KAFKA_CERT_FILE"),
        key_file=_opt_env(env_map, "INTEGRENA_KAFKA_KEY_FILE"),
    )


def _build_critical_escalation_worker(
    *,
    client: Client,
    settings: CellSettings,
    deps: WorkerDependencies,
    oms_url: str,
    workflow_catalog: WorkflowCatalog | None = None,
    on_fatal_error: Callable[[BaseException], Awaitable[None]] | None = None,
) -> Worker:
    oms_publisher = OmsHttpPublisher(
        endpoint_url=oms_url,
        http_client=deps.http_client,
        delivery_executor=deps.delivery_executor,
    )

    async def _resolve_client() -> Result[Client, DomainError]:
        return Result.ok(client)

    notification_trigger = TemporalNotificationDispatchTrigger(client_resolver=_resolve_client)
    escalation_activities = OutageEscalationActivities(
        outage_repo=deps.outage_repo,
        oms_publisher=oms_publisher,
        notification_trigger=notification_trigger,
    )
    outage_batch_activities = OutageBatchActivities(
        meter_asset_repo=deps.meter_asset_repo,
        outage_repo=deps.outage_repo,
        oms_publisher=oms_publisher,
    )
    return build_critical_worker(
        client=client,
        workflow_catalog=workflow_catalog or default_cell_workflow_catalog(),
        activity_handlers=(
            *deps.all_activity_handlers(),
            escalation_activities,
            outage_batch_activities,
        ),
        passthrough_modules=CELL_PASSTHROUGH_MODULES,
        identity=f"{settings.utility_id}-critical-worker",
        on_fatal_error=on_fatal_error,
    )


def _build_temporal_workers(
    *,
    client: Client,
    settings: CellSettings,
    options: WorkerCliOptions,
    deps: WorkerDependencies,
    on_fatal_error: Callable[[BaseException], Awaitable[None]] | None = None,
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
                passthrough_modules=CELL_PASSTHROUGH_MODULES,
                max_requests_per_second=rate_limit,
                identity=f"{settings.utility_id}-{queue_name}-worker",
                on_fatal_error=on_fatal_error,
            )
        )
        task_queues.append(queue_name)
        return workers, task_queues

    workflow_catalog = default_cell_workflow_catalog()

    if options.tier in (WorkerTierOption.CRITICAL, WorkerTierOption.ALL):
        oms_url = _resolve_oms_endpoint_url(settings, options)
        workers.append(
            _build_critical_escalation_worker(
                client=client,
                settings=settings,
                deps=deps,
                oms_url=oms_url,
                workflow_catalog=workflow_catalog,
                on_fatal_error=on_fatal_error,
            )
        )
        task_queues.append(WorkflowTaskQueue.CRITICAL.value)

    if options.tier in (WorkerTierOption.DEFAULT, WorkerTierOption.ALL):
        workers.append(
            build_default_worker(
                client=client,
                workflow_catalog=workflow_catalog,
                activity_handlers=handlers,
                passthrough_modules=CELL_PASSTHROUGH_MODULES,
                identity=f"{settings.utility_id}-default-worker",
                on_fatal_error=on_fatal_error,
            )
        )
        task_queues.append(WorkflowTaskQueue.DEFAULT.value)

    if options.tier in (WorkerTierOption.BATCH, WorkerTierOption.ALL):
        workers.append(
            build_batch_worker(
                client=client,
                workflow_catalog=workflow_catalog,
                activity_handlers=handlers,
                passthrough_modules=CELL_PASSTHROUGH_MODULES,
                identity=f"{settings.utility_id}-batch-worker",
                on_fatal_error=on_fatal_error,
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
                    passthrough_modules=CELL_PASSTHROUGH_MODULES,
                    max_requests_per_second=deps.egress_rate_limits.get(slug),
                    identity=f"{settings.utility_id}-{queue_name}-worker",
                    on_fatal_error=on_fatal_error,
                )
            )
            task_queues.append(queue_name)

    return workers, task_queues


async def run_until_shutdown(
    runner: Callable[[asyncio.Event], Awaitable[None]],
    *,
    role_name: str,
    settings: CellSettings,
) -> None:
    """Run an async worker loop until SIGTERM/SIGINT, logging structured lifecycle events."""
    shutdown_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _request_shutdown(sig_name: str) -> None:
        logger.info(
            "worker_shutdown_signal_received",
            role=role_name,
            utility_id=settings.utility_id,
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
        utility_id=settings.utility_id,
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
            utility_id=settings.utility_id,
            env=settings.env.value,
        )


def _resolve_stream_spec(options: WorkerCliOptions) -> tuple[WorkflowStreamTriggerSpec, str, str]:
    catalog = default_cell_workflow_catalog()
    trigger_name = options.stream_trigger or ""
    spec = catalog.stream_trigger(trigger_name)
    if spec is None:
        registered = ", ".join(item.trigger_name for item in catalog.stream_triggers()) or "none"
        raise ValueError(f"Unknown stream trigger '{trigger_name}' (registered: {registered}).")
    topic = options.stream_topic or spec.topic
    group_id = options.stream_consumer_group or spec.consumer_group
    return spec, topic, group_id


async def run_temporal_worker(settings: CellSettings, options: WorkerCliOptions) -> None:
    """Connect Temporal client and serve the selected workload tier(s) until shutdown."""
    role_name = _resolve_temporal_role_name(options)
    if options.egress_slug is None and options.tier in (
        WorkerTierOption.CRITICAL,
        WorkerTierOption.ALL,
    ):
        _resolve_oms_endpoint_url(settings, options)

    deps = build_worker_dependencies(settings)
    try:
        client = await connect_temporal_client(
            build_temporal_connection_config(
                settings,
                identity=f"{settings.utility_id}-{role_name}-client",
            )
        )
        fatal_errors: list[BaseException] = []

        async def _serve(shutdown_event: asyncio.Event) -> None:
            async def _on_fatal_error(exc: BaseException) -> None:
                fatal_errors.append(exc)
                logger.error(
                    "worker_fatal_error",
                    role=role_name,
                    utility_id=settings.utility_id,
                    error=str(exc),
                )
                shutdown_event.set()

            workers, task_queues = _build_temporal_workers(
                client=client,
                settings=settings,
                options=options,
                deps=deps,
                on_fatal_error=_on_fatal_error,
            )
            logger.info(
                "worker_task_queues_registered",
                role=role_name,
                utility_id=settings.utility_id,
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


async def run_stream_worker(settings: CellSettings, options: WorkerCliOptions) -> None:
    """Run a generic Pub/Sub micro-batch bridge into a ``@stream_trigger`` Temporal workflow."""
    spec, topic, group_id = _resolve_stream_spec(options)
    oms_url = (
        _resolve_oms_endpoint_url(settings, options) if options.enable_critical_worker else None
    )
    role_name = f"stream-{spec.trigger_name}"
    deps = build_worker_dependencies(settings)
    dlq_publisher: MessagePublisherPort | None = None
    try:
        temporal_client = await connect_temporal_client(
            build_temporal_connection_config(
                settings,
                identity=f"{settings.utility_id}-{role_name}-client",
            )
        )
        bridge = TemporalStreamBridge(
            trigger=spec,
            dispatch_workflow=build_temporal_client_dispatcher(temporal_client, spec),
        )
        security = build_kafka_security_config(settings)
        registry = BrokerTransportRegistry(
            (
                KafkaBrokerPlugin(
                    bootstrap_servers=settings.kafka_bootstrap_servers,
                    security=security,
                    client_id=f"{settings.utility_id}-{role_name}",
                ),
            )
        )
        source_uri = f"kafka://{topic}"
        dlq_uri = f"kafka://{dlq_topic_for(topic)}"
        plugin_res = registry.resolve_plugin(source_uri)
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
        dlq_publisher = plugin.build_publisher()
        consumer = plugin.build_consumer(
            source_uri=source_uri,
            group_id=group_id,
            handler=bridge.handle_batch,
            dlq_publisher=dlq_publisher,
            dlq_destination_uri=dlq_uri,
            max_batch_size=spec.max_batch_size,
            max_batch_wait_ms=spec.max_batch_wait_ms,
        )

        fatal_errors: list[BaseException] = []

        async def _serve(shutdown_event: asyncio.Event) -> None:
            async def _on_fatal_error(exc: BaseException) -> None:
                fatal_errors.append(exc)
                logger.error(
                    "worker_fatal_error",
                    role=role_name,
                    utility_id=settings.utility_id,
                    error=str(exc),
                )
                shutdown_event.set()

            async with contextlib.AsyncExitStack() as stack:
                if options.enable_critical_worker and oms_url is not None:
                    escalation_worker = _build_critical_escalation_worker(
                        client=temporal_client,
                        settings=settings,
                        deps=deps,
                        oms_url=oms_url,
                        on_fatal_error=_on_fatal_error,
                    )
                    await stack.enter_async_context(escalation_worker)

                await consumer.start()
                try:
                    await shutdown_event.wait()
                finally:
                    await consumer.stop()

        await run_until_shutdown(_serve, role_name=role_name, settings=settings)
        if fatal_errors:
            raise fatal_errors[0]
    finally:
        try:
            if dlq_publisher is not None:
                await dlq_publisher.close()
        finally:
            await deps.aclose()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for ``python -m worker``."""
    options = parse_worker_cli_args(argv)
    settings = CellSettings.from_env()
    _obs = ObservabilityContainer.from_env(service_name=f"integrena-worker-{options.mode.value}")
    install_process_exception_hooks()
    if options.mode is WorkerMode.STREAM:
        spec, topic, group_id = _resolve_stream_spec(options)
        role_name = f"stream-{spec.trigger_name}"
        if options.check_config:
            validate_worker_startup_config(settings)
            if options.enable_critical_worker:
                _resolve_oms_endpoint_url(settings, options)
            security = build_kafka_security_config(settings)
            logger.info(
                "worker_config_validated",
                role=role_name,
                trigger=spec.trigger_name,
                workflow_type=spec.workflow_type_name,
                task_queue=spec.task_queue.value,
                utility_id=settings.utility_id,
                env=settings.env.value,
                kafka_topic=topic,
                consumer_group=group_id,
                kafka_protocol=security.protocol.value,
                critical_worker_enabled=options.enable_critical_worker,
            )
            return 0
        asyncio.run(run_stream_worker(settings, options))
        return 0

    role_name = _resolve_temporal_role_name(options)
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
    asyncio.run(run_temporal_worker(settings, options))
    return 0
