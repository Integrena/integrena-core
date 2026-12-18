"""Dependency-injected Temporal activity synchronizing an SCD-2 MeterAsset to ERP/CIS."""

from __future__ import annotations

import structlog
from temporalio import activity

from energy.entities.models import (
    MeterAssetRepositoryPort,
    MeterHesBindingRepositoryPort,
)
from energy.workflows.activities._errors import raise_for_domain_error
from energy.workflows.contracts import (
    ErpSyncOutcomeDto,
    SyncMeterAssetActivityRequestDto,
)
from energy.workflows.gateways.enterprise import ErpConnectorRegistry
from temporal import ActivityQueueTarget, activity_tier, raise_temporal_non_retryable_error

logger = structlog.get_logger(__name__)


class MeterAssetSyncActivities:
    """Single-responsibility activity adapter for MeterAsset -> ERP/SAP IS-U master sync."""

    def __init__(
        self,
        *,
        meter_asset_repo: MeterAssetRepositoryPort,
        erp_registry: ErpConnectorRegistry,
        hes_binding_repo: MeterHesBindingRepositoryPort | None = None,
    ) -> None:
        self._meter_asset_repo = meter_asset_repo
        self._erp_registry = erp_registry
        self._hes_binding_repo = hes_binding_repo

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name="energy.sync_meter_asset")
    async def sync_meter_asset(self, req: SyncMeterAssetActivityRequestDto) -> ErpSyncOutcomeDto:
        """Load current SCD-2 MeterAsset and sync idempotently to ERP/CIS."""
        connector_res = self._erp_registry.resolve(req.target_system)
        if connector_res.is_err:
            raise_for_domain_error(connector_res.unwrap_err())
        asset = await self._meter_asset_repo.get_current_by_serial(req.meter_serial)
        if asset is None:
            raise_temporal_non_retryable_error(
                code="ENTITY_NOT_FOUND",
                message=f"MeterAsset '{req.meter_serial}' does not exist.",
            )
        hes_binding = (
            await self._hes_binding_repo.get_by_serial(req.meter_serial)
            if self._hes_binding_repo is not None
            else None
        )
        sync_res = await connector_res.unwrap().sync_meter_asset(
            asset,
            hes_binding=hes_binding,
            idempotency_key=req.idempotency_key,
            external_service_point_id=req.external_service_point_id,
            correlation_id=req.correlation_id,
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
            "meter_asset_synced",
            meter_asset_id=asset.id,
            meter_serial=req.meter_serial,
            target_system=req.target_system,
            correlation_id=req.correlation_id,
            skipped_unchanged=outcome.skipped_unchanged,
        )
        return ErpSyncOutcomeDto(
            canonical_id=asset.id,
            target_system=req.target_system,
            external_entity_id=outcome.external_entity_id,
            delivery_ledger_id=ledger_id,
            skipped_unchanged=outcome.skipped_unchanged,
            parent_wait_timed_out=False,
        )
