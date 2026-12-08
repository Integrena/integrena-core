"""Domain-agnostic Temporal Client & Worker factory enforcing bulkhead isolation and graceful drain."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from concurrent.futures import Executor
from datetime import timedelta
from pathlib import Path
from typing import Never

import structlog
from temporalio.client import Client, TLSConfig
from temporalio.client import Interceptor as ClientInterceptor
from temporalio.converter import DataConverter
from temporalio.worker import Interceptor as WorkerInterceptor
from temporalio.worker import Worker
from temporalio.worker.workflow_sandbox import SandboxedWorkflowRunner, SandboxRestrictions

from temporal.contracts import (
    TemporalConnectionConfig,
    TemporalTlsConfig,
    WorkerPoolSpec,
)

logger = structlog.get_logger(__name__)

# Narrow deterministic passthrough: NEVER pass runtime.py, replayer.py, or filesystem I/O into sandbox.
DEFAULT_PASSTHROUGH_MODULES: tuple[str, ...] = (
    "canonical",
    "temporal.contracts",
    "temporal.errors",
)

type TemporalActivityFn = (
    Callable[[], object]
    | Callable[[Never], object]
    | Callable[[Never, Never], object]
    | Callable[[Never, Never, Never], object]
)


def _read_non_empty_pem(path_str: str, *, label: str) -> bytes:
    path = Path(path_str)
    if not path.is_file():
        raise FileNotFoundError(f"Temporal {label} file not found: '{path_str}'")
    data = path.read_bytes()
    if not data.strip():
        raise ValueError(f"Temporal {label} file is empty: '{path_str}'")
    return data


def _read_cert_key_pair_consistent(cert_path: str, key_path: str) -> tuple[bytes, bytes]:
    """Read mTLS cert/key pair resilient to Kubernetes ESO ``..data`` atomic symlink swaps."""
    cert_p = Path(cert_path)
    key_p = Path(key_path)
    for _attempt in range(3):
        before_cert = cert_p.resolve(strict=False)
        before_key = key_p.resolve(strict=False)
        cert_bytes = _read_non_empty_pem(cert_path, label="client_cert_path")
        key_bytes = _read_non_empty_pem(key_path, label="client_key_path")
        after_cert = cert_p.resolve(strict=False)
        after_key = key_p.resolve(strict=False)
        if before_cert == after_cert and before_key == after_key:
            return cert_bytes, key_bytes
    raise RuntimeError(
        "mTLS certificate/key rotation occurred concurrently across retries; unable to load a consistent pair."
    )


def load_temporal_tls_config(tls: TemporalTlsConfig) -> TLSConfig:
    """Load PEM certificate files from disk into a Temporal SDK TLSConfig."""
    root_ca = (
        _read_non_empty_pem(tls.ca_cert_path, label="ca_cert_path") if tls.ca_cert_path else None
    )
    client_cert: bytes | None = None
    client_key: bytes | None = None
    if tls.client_cert_path and tls.client_key_path:
        client_cert, client_key = _read_cert_key_pair_consistent(
            tls.client_cert_path,
            tls.client_key_path,
        )
    return TLSConfig(
        server_root_ca_cert=root_ca,
        client_cert=client_cert,
        client_private_key=client_key,
        domain=tls.domain,
    )


async def connect_temporal_client(
    config: TemporalConnectionConfig,
    *,
    data_converter: DataConverter | None = None,
    interceptors: Sequence[ClientInterceptor] = (),
) -> Client:
    """Connect to the Utility Cell Temporal Server with off-loop mTLS PEM loading."""
    tls_arg: TLSConfig | bool = (
        await asyncio.to_thread(load_temporal_tls_config, config.tls)
        if config.tls is not None
        else False
    )
    client = await Client.connect(
        config.target_host,
        namespace=config.namespace,
        tls=tls_arg,
        identity=config.identity,
        data_converter=data_converter or DataConverter.default,
        interceptors=list(interceptors),
    )
    logger.info(
        "temporal_client_connected",
        target_host=config.target_host,
        namespace=config.namespace,
        tls_enabled=config.tls is not None,
    )
    return client


def build_sandbox_runner(
    *,
    passthrough_modules: Sequence[str] = (),
) -> SandboxedWorkflowRunner:
    """Create a deterministic SandboxedWorkflowRunner allowing pure DTO/contract modules."""
    validated: list[str] = list(DEFAULT_PASSTHROUGH_MODULES)
    for mod in passthrough_modules:
        cleaned = mod.strip()
        if not cleaned:
            raise ValueError("passthrough_modules entries must be non-empty")
        if cleaned not in validated:
            validated.append(cleaned)
    restrictions = SandboxRestrictions.default.with_passthrough_modules(*validated)
    return SandboxedWorkflowRunner(restrictions=restrictions)


def build_temporal_worker(
    *,
    client: Client,
    pool_spec: WorkerPoolSpec,
    workflows: Sequence[type[object]] = (),
    activities: Sequence[TemporalActivityFn] = (),
    passthrough_modules: Sequence[str] = (),
    interceptors: Sequence[WorkerInterceptor] = (),
    activity_executor: Executor | None = None,
    on_fatal_error: Callable[[BaseException], Awaitable[None]] | None = None,
) -> Worker:
    """Assemble an isolated Temporal Worker enforcing rate limits, graceful drain, and sandbox determinism."""
    if not workflows and not activities:
        raise ValueError(
            "At least one workflow or activity must be registered on a Temporal Worker"
        )

    logger.info(
        "temporal_worker_configured",
        task_queue=pool_spec.task_queue,
        workflow_count=len(workflows),
        activity_count=len(activities),
        max_task_queue_activities_per_second=pool_spec.max_task_queue_activities_per_second,
        graceful_shutdown_timeout_seconds=pool_spec.graceful_shutdown_timeout_seconds,
        build_id=pool_spec.build_id,
    )
    return Worker(
        client,
        task_queue=pool_spec.task_queue,
        workflows=list(workflows),
        activities=list(activities),
        activity_executor=activity_executor,
        interceptors=list(interceptors),
        build_id=pool_spec.build_id,
        identity=pool_spec.identity,
        max_cached_workflows=pool_spec.max_cached_workflows,
        max_concurrent_activities=pool_spec.max_concurrent_activities,
        max_concurrent_workflow_tasks=pool_spec.max_concurrent_workflow_tasks,
        max_task_queue_activities_per_second=pool_spec.max_task_queue_activities_per_second,
        max_activities_per_second=pool_spec.max_activities_per_second,
        graceful_shutdown_timeout=timedelta(seconds=pool_spec.graceful_shutdown_timeout_seconds),
        on_fatal_error=on_fatal_error,
        workflow_runner=build_sandbox_runner(passthrough_modules=passthrough_modules),
    )
