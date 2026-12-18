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

import asyncio
from collections.abc import Mapping, Sequence

import structlog

from config import RuntimeSettings
from observability import ObservabilityContainer, install_process_exception_hooks
from runtime import load_module_manifests
from runtime.worker import resolve_worker_modules
from temporal import WorkflowTaskQueue
from worker.catalog import build_cell_stream_triggers, build_cell_workflow_catalog
from worker.cli import (
    WorkerCliOptions,
    WorkerMode,
    WorkerTierOption,
    parse_worker_cli_args,
)
from worker.dependencies import (
    build_kafka_security_config,
    validate_worker_startup_config,
)
from worker.stream_runner import (
    _resolve_stream_specs,
    run_stream_consumer_loop,
    run_stream_worker,
)
from worker.temporal_runner import (
    TemporalWorkerFactories,
    _build_critical_tier_worker,
    _build_temporal_workers,
    _resolve_temporal_role_name,
    run_temporal_worker,
    run_until_shutdown,
)

logger = structlog.get_logger(__name__)


def main(
    argv: Sequence[str] | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> int:
    """CLI entrypoint for ``python -m worker``."""
    options = parse_worker_cli_args(argv, environ=environ)
    settings = RuntimeSettings.from_env(environ)
    _obs = ObservabilityContainer.from_env(
        service_name=f"integrena-worker-{options.mode.value}",
        environ=environ,
    )
    install_process_exception_hooks()
    if options.mode is WorkerMode.STREAM:
        resolved_manifests = load_module_manifests(settings.enabled_modules)
        resolved_modules = resolve_worker_modules(resolved_manifests)
        workflow_catalog = build_cell_workflow_catalog(resolved_modules)
        triggers_map = build_cell_stream_triggers(resolved_manifests, workflow_catalog)
        resolved_specs = _resolve_stream_specs(options, stream_triggers=triggers_map)
        role_name = (
            f"stream-{resolved_specs[0][0].trigger_name}"
            if len(resolved_specs) == 1
            else "stream-all"
        )
        if options.check_config:
            validate_worker_startup_config(
                settings,
                environ=environ,
                worker_modules=resolved_modules,
            )
            security = build_kafka_security_config(settings, environ=environ)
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
                manifests=resolved_manifests,
                worker_modules=resolved_modules,
                workflow_catalog=workflow_catalog,
            )
        )
        return 0

    role_name = _resolve_temporal_role_name(options)
    if options.check_config:
        resolved_manifests = load_module_manifests(settings.enabled_modules)
        resolved_modules = resolve_worker_modules(resolved_manifests)
        validate_worker_startup_config(
            settings,
            environ=environ,
            worker_modules=resolved_modules,
        )
        workflow_catalog = build_cell_workflow_catalog(resolved_modules)
        if options.egress_slug is not None:
            if not resolved_modules:
                raise ValueError(
                    f"Egress worker '{options.egress_slug}' has no enabled modules "
                    "providing outbound egress activities."
                )
        elif options.tier in (WorkerTierOption.CRITICAL, WorkerTierOption.BATCH):
            target_queue = WorkflowTaskQueue(options.tier.value)
            if not workflow_catalog.workflows_for_tier(target_queue) and not resolved_modules:
                raise ValueError(
                    f"Temporal tier '{options.tier.value}' has no registered workflows or "
                    "modules enabled."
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


__all__ = [
    "TemporalWorkerFactories",
    "WorkerCliOptions",
    "WorkerMode",
    "WorkerTierOption",
    "_build_critical_tier_worker",
    "_build_temporal_workers",
    "_resolve_stream_specs",
    "_resolve_temporal_role_name",
    "main",
    "parse_worker_cli_args",
    "run_stream_consumer_loop",
    "run_stream_worker",
    "run_temporal_worker",
    "run_until_shutdown",
]
