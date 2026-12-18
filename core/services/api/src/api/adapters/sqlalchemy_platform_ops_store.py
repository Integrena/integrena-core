"""Layer-1 PostgreSQL PlatformOpsStorePort adapter (zero vertical solution tables)."""

from __future__ import annotations

import asyncio
from datetime import datetime

import structlog
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from audit import (
    OperatorAuditEntry,
    SqlAlchemyAuditLogRepository,
    SqlAlchemyRawEventAuditRepository,
)
from connections import SqlAlchemySyncRunRepository
from database import SessionProviderPort, run_db_write_result
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
    SqlAlchemyDeliveryLedgerRepository,
)
from http_api import (
    WORKFLOW_PREFIX_SYNC,
    OpsPage,
    PlatformOpsStorePort,
    WorkflowPipelineContext,
    extract_workflow_correlation_id,
    strip_tenant_workflow_prefix,
)
from seedwork import DomainError, Result

logger = structlog.get_logger(__name__)

_PING_TIMEOUT_SECONDS = 5.0


class SqlAlchemyPlatformOpsStore(PlatformOpsStorePort):
    """Production Layer-1 PostgreSQL operational store using REPEATABLE READ snapshot reads."""

    def __init__(self, *, db_provider: SessionProviderPort) -> None:
        self._db_provider = db_provider

    async def ping(self) -> bool:
        try:
            async with self._db_provider.session() as session:
                await asyncio.wait_for(
                    session.execute(text("SELECT 1")),
                    timeout=_PING_TIMEOUT_SECONDS,
                )
            return True
        except (SQLAlchemyError, OSError, TimeoutError):
            logger.exception("platform_ops_store_ping_failed")
            return False

    async def list_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[DeliveryLedgerEntry]:
        async with self._db_provider.read_only_snapshot_session() as session:
            repo = SqlAlchemyDeliveryLedgerRepository(session)
            items = await repo.list_deliveries(
                target_system=target_system,
                status=status,
                correlation_id=correlation_id,
                external_ack_id=external_ack_id,
                from_utc=from_utc,
                to_utc=to_utc,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_deliveries(
                target_system=target_system,
                status=status,
                correlation_id=correlation_id,
                external_ack_id=external_ack_id,
                from_utc=from_utc,
                to_utc=to_utc,
            )
            return OpsPage(items=items, total_count=total)

    async def get_delivery_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        async with self._db_provider.session() as session:
            return await SqlAlchemyDeliveryLedgerRepository(session).get_by_id(delivery_id)

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        res = await run_db_write_result(
            self._db_provider,
            lambda s: SqlAlchemyAuditLogRepository(s).append(entry),
        )
        if res.is_err:
            err = res.unwrap_err()
            logger.error(
                "audit_log_append_failed",
                audit_id=entry.id,
                action=entry.action,
                resource_id=entry.resource_id,
                error_code=err.code,
                error_category=err.category.value,
            )
        return res

    async def list_audit_log(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[OperatorAuditEntry]:
        async with self._db_provider.read_only_snapshot_session() as session:
            repo = SqlAlchemyAuditLogRepository(session)
            items = await repo.list_recent(
                actor_subject=actor_subject,
                action=action,
                resource_type=resource_type,
                resource_id=resource_id,
                from_utc=from_utc,
                to_utc=to_utc,
                limit=limit,
                offset=offset,
            )
            total = await repo.count_recent(
                actor_subject=actor_subject,
                action=action,
                resource_type=resource_type,
                resource_id=resource_id,
                from_utc=from_utc,
                to_utc=to_utc,
            )
            return OpsPage(items=items, total_count=total)

    async def get_platform_workflow_context(
        self, *, workflow_id: str, workflow_type: str
    ) -> WorkflowPipelineContext:
        """Resolve platform-owned inbound raw event and outbound deliveries for one workflow."""
        _ = workflow_type
        clean_wf = workflow_id.strip()
        if not clean_wf:
            return WorkflowPipelineContext()
        unprefixed_wf = strip_tenant_workflow_prefix(clean_wf)
        corr_id = extract_workflow_correlation_id(clean_wf)

        async with self._db_provider.read_only_snapshot_session() as session:
            delivery_repo = SqlAlchemyDeliveryLedgerRepository(session)
            raw_repo = SqlAlchemyRawEventAuditRepository(session)
            sync_repo = SqlAlchemySyncRunRepository(session)

            if unprefixed_wf.startswith(WORKFLOW_PREFIX_SYNC):
                sync_corr = await sync_repo.get_correlation_id_by_workflow_id(clean_wf)
                if not sync_corr and unprefixed_wf != clean_wf:
                    sync_corr = await sync_repo.get_correlation_id_by_workflow_id(unprefixed_wf)
                if sync_corr and sync_corr.strip():
                    corr_id = sync_corr.strip()
            raw_event = await raw_repo.get_by_correlation_id(corr_id)
            if raw_event is None and corr_id != clean_wf:
                raw_event = await raw_repo.get_by_correlation_id(clean_wf)
            deliveries = tuple(
                await delivery_repo.find_matching_queries((corr_id, clean_wf), limit=50)
            )
            return WorkflowPipelineContext(
                correlation_id=corr_id,
                raw_event=raw_event,
                deliveries=deliveries,
                batch_records=(),
            )
