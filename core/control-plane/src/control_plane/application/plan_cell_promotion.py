"""Use Case for planning Dedicated Cell promotion & applying per-tenant write-fence."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import structlog

from control_plane.domain import (
    DEFAULT_RESOLVER_TTL_SECONDS,
    ControlPlaneIdPrefix,
    DedicatedCellExportPlan,
    PromotionState,
    ShardState,
    TenantLifecycleStatus,
    TenantRoutingStatus,
)
from control_plane.ports import (
    CellPromotionRepositoryPort,
    SaaSTenantRepositoryPort,
    ShardPlacementPort,
)
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    ValidationError,
    generate_id,
    normalize_optional_utc,
)

logger = structlog.get_logger(__name__)


def _utc_clock() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class PlanDedicatedCellPromotionCommand:
    """Co-located CQRS command freezing writes and scheduling Dedicated Cell snapshot extraction."""

    tenant_id: str
    target_cell_name: str
    resolver_ttl_seconds: int = DEFAULT_RESOLVER_TTL_SECONDS


class PlanDedicatedCellPromotionUseCase:
    """Records export plan BEFORE fencing per-tenant writes prior to cutover."""

    def __init__(
        self,
        *,
        tenants: SaaSTenantRepositoryPort,
        promotions: CellPromotionRepositoryPort,
        shard_placement: ShardPlacementPort,
        cache_invalidator: Callable[[str], None] | None = None,
        clock: Callable[[], datetime] = _utc_clock,
    ) -> None:
        self._tenants = tenants
        self._promotions = promotions
        self._placement = shard_placement
        self._cache_invalidator = cache_invalidator
        self._clock = clock

    async def execute(
        self, command: PlanDedicatedCellPromotionCommand
    ) -> Result[DedicatedCellExportPlan, DomainError]:
        clean_target = command.target_cell_name.strip()
        if not clean_target or command.resolver_ttl_seconds < 0:
            return Result.fail(
                ValidationError(
                    code="INVALID_PROMOTION_PLAN",
                    message="target_cell_name must be non-empty and resolver_ttl_seconds >= 0.",
                )
            )
        tenant = await self._tenants.get_by_id(command.tenant_id)
        if tenant is None:
            return Result.fail(
                NotFoundError(
                    code="TENANT_NOT_FOUND", message=f"Tenant '{command.tenant_id}' not found."
                )
            )
        if tenant.lifecycle_status is not TenantLifecycleStatus.ACTIVE:
            return Result.fail(
                ConflictError(
                    code="TENANT_NOT_ACTIVE",
                    message=f"Tenant '{tenant.tenant_id}' must be active before promotion.",
                )
            )

        existing = await self._promotions.get_latest_for_tenant(tenant.tenant_id)
        if existing is not None and existing.state in (
            PromotionState.EXPORT_READY,
            PromotionState.COMPLETED,
        ):
            return Result.fail(
                ConflictError(
                    code="PROMOTION_ALREADY_EXISTS",
                    message=(
                        f"Tenant '{tenant.tenant_id}' already has promotion plan '{existing.id}' "
                        f"in state '{existing.state.value}'."
                    ),
                )
            )

        now_res = normalize_optional_utc(self._clock(), field_name="clock")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now_utc = now_res.unwrap()
        cutover_at = now_utc + timedelta(seconds=command.resolver_ttl_seconds)

        # Persist plan FIRST so failed write-fencing never leaves phantom untracked fencing.
        plan = DedicatedCellExportPlan(
            id=generate_id(ControlPlaneIdPrefix.EXPORT_PLAN.value),
            tenant_id=tenant.tenant_id,
            target_cell_name=clean_target,
            state=PromotionState.EXPORT_READY,
            cutover_earliest_at_utc=cutover_at,
            created_at_utc=now_utc,
            updated_at_utc=now_utc,
        )
        saved = await self._promotions.save(plan)
        if saved.is_err:
            return Result.fail(saved.unwrap_err())

        fence_res = await self._placement.update_tenant_routing_state(
            tenant_id=tenant.tenant_id,
            tenant_status=TenantRoutingStatus.EXPORTING,
            binding_status=ShardState.WRITE_FENCED,
        )
        if fence_res.is_err:
            return Result.fail(fence_res.unwrap_err())

        if self._cache_invalidator is not None:
            self._cache_invalidator(tenant.tenant_id)

        logger.info(
            "cell_promotion_fenced",
            tenant_id=tenant.tenant_id,
            target_cell=clean_target,
            cutover_earliest=cutover_at.isoformat(),
        )
        return saved


__all__ = ["PlanDedicatedCellPromotionCommand", "PlanDedicatedCellPromotionUseCase"]
