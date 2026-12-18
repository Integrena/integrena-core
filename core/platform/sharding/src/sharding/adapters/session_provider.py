"""SessionProviderPort implementation resolving active TenantContext and binding PG RLS."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator

from sqlalchemy import event, text
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session, SessionTransaction

from database import SessionProviderPort
from sharding.adapters.database_router import DatabaseRouter
from sharding.application.read_consistency_policies import (
    StrictPrimaryPolicy,
    TokenBucketWriterFallbackBulkhead,
)
from sharding.domain.constants import ReadTargetRole, ShardResolutionStatus
from sharding.domain.context import require_tenant_context
from sharding.domain.topology import ShardEndpointDTO
from sharding.ports.read_consistency_port import (
    ReadConsistencyPolicyPort,
    ReplicaWatermarkProbePort,
    WriterFallbackBulkheadPort,
)
from sharding.ports.shard_resolver_port import CellularShardResolverPort

_UNKNOWN_FAILURE_REASON = "unknown"


def _raise_for_resolution_failure(
    status: ShardResolutionStatus,
    reason: str,
    tenant_id: str,
) -> ShardEndpointDTO:
    if status is ShardResolutionStatus.WRITE_FENCED:
        raise RuntimeError(
            f"SHARD_WRITE_FENCED: Shard for tenant '{tenant_id}' is undergoing write-fenced cutover."
        )
    raise LookupError(
        f"TENANT_SHARD_NOT_FOUND: Unable to resolve active shard for tenant '{tenant_id}' ({reason})."
    )


class TenantScopedSessionProvider(SessionProviderPort):
    """Fail-closed multi-tenant SessionProviderPort bound to active ``TenantContext`` and PG RLS."""

    def __init__(
        self,
        *,
        resolver: CellularShardResolverPort,
        router: DatabaseRouter,
        read_policy: ReadConsistencyPolicyPort | None = None,
        fallback_bulkhead: WriterFallbackBulkheadPort | None = None,
        watermark_probe: ReplicaWatermarkProbePort | None = None,
    ) -> None:
        self._resolver = resolver
        self._router = router
        self._read_policy: ReadConsistencyPolicyPort = read_policy or StrictPrimaryPolicy()
        self._bulkhead: WriterFallbackBulkheadPort = (
            fallback_bulkhead or TokenBucketWriterFallbackBulkhead()
        )
        self._watermark_probe = watermark_probe

    async def _resolve_endpoint(
        self, *, allow_write_fenced: bool = False
    ) -> tuple[str, ShardEndpointDTO]:
        ctx_res = require_tenant_context()
        if ctx_res.is_err:
            err = ctx_res.unwrap_err()
            raise PermissionError(f"{err.code}: {err.message}")
        ctx = ctx_res.unwrap()
        outcome = (
            await self._resolver.resolve_subject_endpoint(
                ctx.tenant_id,
                ctx.subject_key,
                for_write=not allow_write_fenced,
            )
            if ctx.subject_key is not None
            else await self._resolver.resolve_tenant_endpoint(ctx.tenant_id)
        )
        endpoint = outcome.endpoint
        if endpoint is None or outcome.status is ShardResolutionStatus.NOT_FOUND:
            reason = outcome.reason.value if outcome.reason is not None else _UNKNOWN_FAILURE_REASON
            return ctx.tenant_id, _raise_for_resolution_failure(
                outcome.status, reason, ctx.tenant_id
            )
        if not allow_write_fenced and outcome.status is not ShardResolutionStatus.RESOLVED:
            reason = outcome.reason.value if outcome.reason is not None else _UNKNOWN_FAILURE_REASON
            return ctx.tenant_id, _raise_for_resolution_failure(
                outcome.status, reason, ctx.tenant_id
            )
        return ctx.tenant_id, endpoint

    @contextlib.asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        """Yield a Primary Writer AsyncSession binding transaction-local PG RLS on every begin."""
        tenant_id, endpoint = await self._resolve_endpoint()
        writer_pool = f"{endpoint.shard_id}:{ReadTargetRole.WRITER.value}"
        async with self._router.tenant_session(
            tenant_id=tenant_id,
            shard_key=writer_pool,
            shard_url=endpoint.writer_dsn,
        ) as session:

            def _bind_rls_on_begin(
                _sync_session: Session,
                _transaction: SessionTransaction,
                connection: Connection,
            ) -> None:
                connection.execute(
                    text("SELECT set_config('app.tenant_id', :tenant_id, true)"),
                    {"tenant_id": tenant_id},
                )

            event.listen(session.sync_session, "after_begin", _bind_rls_on_begin)
            try:
                yield session
            finally:
                event.remove(session.sync_session, "after_begin", _bind_rls_on_begin)

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncSession]:
        """Yield an auto-committing ACID transaction with transaction-local PG RLS."""
        tenant_id, endpoint = await self._resolve_endpoint()
        writer_pool = f"{endpoint.shard_id}:{ReadTargetRole.WRITER.value}"
        async with (
            self._router.tenant_session(
                tenant_id=tenant_id,
                shard_key=writer_pool,
                shard_url=endpoint.writer_dsn,
            ) as session,
            session.begin(),
        ):
            await self._router.bind_tenant_rls(session, tenant_id=tenant_id)
            yield session

    @contextlib.asynccontextmanager
    async def read_only_snapshot_session(self) -> AsyncIterator[AsyncSession]:
        """Yield a REPEATABLE READ READ ONLY snapshot session bound to the selected shard role."""
        tenant_id, endpoint = await self._resolve_endpoint(allow_write_fenced=True)
        route = self._read_policy.select_route(
            endpoint,
            self._watermark_probe,
            self._bulkhead,
        )
        async with self._router.tenant_read_session(
            tenant_id=tenant_id,
            pool_key=route.pool_key,
            target_dsn=route.target_dsn,
        ) as session:
            yield session
