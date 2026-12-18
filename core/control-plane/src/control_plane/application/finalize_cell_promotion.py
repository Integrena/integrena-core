"""Use Case for finalizing Dedicated Cell cutover once resolver L1 TTL has drained."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

from control_plane.domain import (
    DedicatedCellExportPlan,
    PromotionState,
    SaaSTenant,
    ShardState,
    TenantLifecycleStatus,
    TenantRoutingStatus,
)
from control_plane.ports import (
    CellPromotionRepositoryPort,
    SaaSTenantRepositoryPort,
    ShardPlacementPort,
)
from seedwork import ConflictError, DomainError, NotFoundError, Result, normalize_optional_utc


def _utc_clock() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class FinalizeDedicatedCellPromotionCommand:
    """Complete Dedicated Cell cutover after resolver L1 TTL cache drain window expires."""

    tenant_id: str


class FinalizeDedicatedCellPromotionUseCase:
    """Verifies drain window, suspends shared-plane routing & tenant lifecycle, completes plan."""

    def __init__(
        self,
        *,
        tenants: SaaSTenantRepositoryPort,
        promotions: CellPromotionRepositoryPort,
        shard_placement: ShardPlacementPort,
        clock: Callable[[], datetime] = _utc_clock,
    ) -> None:
        self._tenants = tenants
        self._promotions = promotions
        self._placement = shard_placement
        self._clock = clock

    async def execute(
        self, command: FinalizeDedicatedCellPromotionCommand
    ) -> Result[DedicatedCellExportPlan, DomainError]:
        plan = await self._promotions.get_latest_for_tenant(command.tenant_id)
        if plan is None:
            return Result.fail(
                NotFoundError(
                    code="PROMOTION_PLAN_NOT_FOUND",
                    message=f"No promotion plan found for tenant '{command.tenant_id}'.",
                )
            )
        if plan.state is not PromotionState.EXPORT_READY:
            return Result.fail(
                ConflictError(
                    code="PROMOTION_INVALID_STATE",
                    message=f"Promotion plan '{plan.id}' is in state '{plan.state.value}'.",
                )
            )

        now_res = normalize_optional_utc(self._clock(), field_name="clock")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now_utc = now_res.unwrap()
        if now_utc < plan.cutover_earliest_at_utc:
            return Result.fail(
                ConflictError(
                    code="PROMOTION_DRAIN_WINDOW_ACTIVE",
                    message=(
                        "Shared-shard resolver L1 cache drain window has not elapsed yet "
                        f"(earliest cutover: {plan.cutover_earliest_at_utc.isoformat()})."
                    ),
                )
            )

        route_res = await self._placement.update_tenant_routing_state(
            tenant_id=plan.tenant_id,
            tenant_status=TenantRoutingStatus.SUSPENDED,
            binding_status=ShardState.INACTIVE,
        )
        if route_res.is_err:
            return Result.fail(route_res.unwrap_err())

        tenant = await self._tenants.get_by_id(plan.tenant_id)
        if tenant is not None and tenant.lifecycle_status is not TenantLifecycleStatus.SUSPENDED:
            suspend_res = await self._tenants.save(
                SaaSTenant(
                    tenant_id=tenant.tenant_id,
                    name=tenant.name,
                    slug=tenant.slug,
                    plan_tier=tenant.plan_tier,
                    root_org_unit_id=tenant.root_org_unit_id,
                    lifecycle_status=TenantLifecycleStatus.SUSPENDED,
                    idp_issuer=tenant.idp_issuer,
                    idp_realm_name=tenant.idp_realm_name,
                    created_at_utc=tenant.created_at_utc,
                    updated_at_utc=now_utc,
                )
            )
            if suspend_res.is_err:
                return Result.fail(suspend_res.unwrap_err())

        return await self._promotions.save(
            DedicatedCellExportPlan(
                id=plan.id,
                tenant_id=plan.tenant_id,
                target_cell_name=plan.target_cell_name,
                state=PromotionState.COMPLETED,
                cutover_earliest_at_utc=plan.cutover_earliest_at_utc,
                created_at_utc=plan.created_at_utc,
                updated_at_utc=now_utc,
            )
        )


__all__ = ["FinalizeDedicatedCellPromotionCommand", "FinalizeDedicatedCellPromotionUseCase"]
