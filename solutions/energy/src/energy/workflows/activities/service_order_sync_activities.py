"""Dependency-injected Temporal activity synchronizing a canonical ServiceOrder to ERP/CIS."""

from __future__ import annotations

import structlog
from temporalio import activity

from energy.entities.models import ServiceOrderRepositoryPort
from energy.workflows.activities._errors import raise_for_domain_error
from energy.workflows.contracts import (
    ErpSyncOutcomeDto,
    SyncServiceOrderActivityRequestDto,
)
from energy.workflows.gateways.enterprise import ErpConnectorRegistry
from temporal import ActivityQueueTarget, activity_tier, raise_temporal_non_retryable_error

logger = structlog.get_logger(__name__)


class ServiceOrderSyncActivities:
    """Single-responsibility activity adapter for ServiceOrder -> ERP/SAP IS-U sync."""

    def __init__(
        self,
        *,
        service_order_repo: ServiceOrderRepositoryPort,
        erp_registry: ErpConnectorRegistry,
    ) -> None:
        self._service_order_repo = service_order_repo
        self._erp_registry = erp_registry

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name="energy.sync_service_order")
    async def sync_service_order(
        self, req: SyncServiceOrderActivityRequestDto
    ) -> ErpSyncOutcomeDto:
        """Load authoritative canonical ServiceOrder and sync idempotently to ERP."""
        connector_res = self._erp_registry.resolve(req.target_system)
        if connector_res.is_err:
            raise_for_domain_error(connector_res.unwrap_err())
        order = await self._service_order_repo.get_by_id(req.service_order_id)
        if order is None:
            raise_temporal_non_retryable_error(
                code="ENTITY_NOT_FOUND",
                message=f"ServiceOrder '{req.service_order_id}' does not exist.",
            )
        sync_res = await connector_res.unwrap().sync_service_order(
            order,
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
            "service_order_synced",
            service_order_id=req.service_order_id,
            target_system=req.target_system,
            correlation_id=req.correlation_id,
            skipped_unchanged=outcome.skipped_unchanged,
        )
        return ErpSyncOutcomeDto(
            canonical_id=req.service_order_id,
            target_system=req.target_system,
            external_entity_id=outcome.external_entity_id,
            delivery_ledger_id=ledger_id,
            skipped_unchanged=outcome.skipped_unchanged,
            parent_wait_timed_out=False,
        )
