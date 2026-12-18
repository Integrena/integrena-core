"""Internal Temporal connection pool and tenant-scoping support for TemporalOpsAdapter."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence

import structlog
from temporalio.client import Client
from temporalio.client import Interceptor as ClientInterceptor
from temporalio.service import RPCError

from security import scrub_string_value
from seedwork import DomainError, ErrorCategory, Result, TransientError
from temporal import (
    TemporalConnectionConfig,
    WorkflowTaskQueue,
    WorkflowTenantScopePort,
    connect_temporal_client,
)

logger = structlog.get_logger(__name__)

DEFAULT_WORKFLOW_TASK_QUEUE = WorkflowTaskQueue.DEFAULT.value

type TemporalClientConnector = Callable[[TemporalConnectionConfig], Awaitable[Client]]


class TemporalOpsRuntime:
    """Lazy-connecting, thread-safe Temporal client manager with tenant scope helpers."""

    def __init__(
        self,
        *,
        connection_config: TemporalConnectionConfig,
        client_connector: TemporalClientConnector | None = None,
        workflow_scope: WorkflowTenantScopePort | None = None,
        client_interceptors: Sequence[ClientInterceptor] = (),
    ) -> None:
        self._config = connection_config
        self._client_interceptors = tuple(client_interceptors)
        if client_connector is not None:
            self._connect: TemporalClientConnector = client_connector
        elif self._client_interceptors:
            interceptors = self._client_interceptors

            async def _connect_with_interceptors(cfg: TemporalConnectionConfig) -> Client:
                return await connect_temporal_client(cfg, interceptors=interceptors)

            self._connect = _connect_with_interceptors
        else:
            self._connect = connect_temporal_client
        self._workflow_scope = workflow_scope
        self._client: Client | None = None
        self._connect_lock = asyncio.Lock()

    def scope_workflow_id(self, raw_id: str) -> Result[str, DomainError]:
        if self._workflow_scope is None:
            return Result.ok(raw_id)
        return self._workflow_scope.format_workflow_id(raw_id)

    def scope_schedule_id(self, raw_id: str) -> Result[str, DomainError]:
        if self._workflow_scope is None:
            return Result.ok(raw_id)
        return self._workflow_scope.format_schedule_id(raw_id)

    def assert_owned_id(self, raw_id: str) -> Result[str, DomainError]:
        if self._workflow_scope is None:
            return Result.ok(raw_id)
        return self._workflow_scope.assert_owned_id(raw_id)

    def visibility_query(self) -> Result[str | None, DomainError]:
        if self._workflow_scope is None:
            return Result.ok(None)
        vis_res = self._workflow_scope.scope_visibility_query("")
        if vis_res.is_err:
            return Result.fail(vis_res.unwrap_err())
        return Result.ok(vis_res.unwrap())

    async def ensure_client(self) -> Result[Client, DomainError]:
        if self._client is not None:
            return Result.ok(self._client)
        async with self._connect_lock:
            if self._client is not None:
                return Result.ok(self._client)
            try:
                client = await self._connect(self._config)
            except (RPCError, TimeoutError, OSError, RuntimeError, ValueError) as exc:
                logger.exception(
                    "temporal_client_connect_unavailable",
                    target_host=self._config.target_host,
                    namespace=self._config.namespace,
                    error=scrub_string_value(str(exc)),
                )
                return Result.fail(
                    TransientError(
                        code="TEMPORAL_UNAVAILABLE",
                        message=f"Temporal Server at '{self._config.target_host}' is unavailable.",
                        remediation_hint=(
                            "Verify Temporal Server health and Temporal address configuration."
                        ),
                    )
                )
            self._client = client
            return Result.ok(client)

    async def reset_client(self) -> None:
        async with self._connect_lock:
            self._client = None

    async def invalidate_client_if_transient[T](
        self, result: Result[T, DomainError]
    ) -> Result[T, DomainError]:
        if result.is_err and result.unwrap_err().category is ErrorCategory.TRANSIENT:
            await self.reset_client()
        return result
