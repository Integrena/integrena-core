"""Dependency-injected Temporal activity synchronizing a canonical WorkOrder to ERP/FSM."""

from __future__ import annotations

import structlog
from temporalio import activity

from energy.entities.models import WorkOrderRepositoryPort
from energy.workflows.activities._errors import raise_for_domain_error
from energy.workflows.contracts import (
    ErpSyncOutcomeDto,
    SyncWorkOrderActivityRequestDto,
)
from energy.workflows.gateways.enterprise import ErpConnectorRegistry
from temporal import ActivityQueueTarget, activity_tier, raise_temporal_non_retryable_error

logger = structlog.get_logger(__name__)


class WorkOrderSyncActivities:
    """Single-responsibility activity adapter for WorkOrder -> ERP/Maximo sync."""

    def __init__(
        self,
        *,
        work_order_repo: WorkOrderRepositoryPort,
        erp_registry: ErpConnectorRegistry,
    ) -> None:
        self._work_order_repo = work_order_repo
        self._erp_registry = erp_registry

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name="energy.sync_work_order")
    async def sync_work_order(self, req: SyncWorkOrderActivityRequestDto) -> ErpSyncOutcomeDto:
        """Load authoritative canonical WorkOrder and sync idempotently to ERP/FSM."""
        connector_res = self._erp_registry.resolve(req.target_system)
        if connector_res.is_err:
            raise_for_domain_error(connector_res.unwrap_err())
        work_order = await self._work_order_repo.get_by_id(req.work_order_id)
        if work_order is None:
            raise_temporal_non_retryable_error(
                code="ENTITY_NOT_FOUND",
                message=f"WorkOrder '{req.work_order_id}' does not exist.",
            )
        sync_res = await connector_res.unwrap().sync_work_order(
            work_order,
            idempotency_key=req.idempotency_key,
            external_service_point_id=req.external_service_point_id,
        )
        if sync_res.is_err:
            raise_for_domain_error(sync_res.unwrap_err())

        outcome = sync_res.unwrap()
        ledger_id = (
            outcome.delivery_receipt.delivery_ledger_id
            if outcome.delivery_receipt is not None
            else None
        )
        logger.info(
            "work_order_synced",
            work_order_id=req.work_order_id,
            target_system=req.target_system,
            correlation_id=req.correlation_id,
            skipped_unchanged=outcome.skipped_unchanged,
        )
        return ErpSyncOutcomeDto(
            canonical_id=req.work_order_id,
            target_system=req.target_system,
            external_entity_id=outcome.external_entity_id,
            delivery_ledger_id=ledger_id,
            skipped_unchanged=outcome.skipped_unchanged,
            parent_wait_timed_out=False,
        )
