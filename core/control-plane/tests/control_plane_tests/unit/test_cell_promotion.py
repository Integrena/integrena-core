"""Unit tests for Dedicated Cell promotion planning, write-fencing, and cutover."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from control_plane.application import (
    FinalizeDedicatedCellPromotionCommand,
    FinalizeDedicatedCellPromotionUseCase,
    PlanDedicatedCellPromotionCommand,
    PlanDedicatedCellPromotionUseCase,
    ProvisionTenantCommand,
    ProvisionTenantUseCase,
)
from control_plane.domain import (
    PromotionState,
    ShardState,
    TenantLifecycleStatus,
    TenantRoutingStatus,
)
from control_plane.testing import (
    InMemoryCellPromotionRepository,
    InMemoryIdempotencyRepository,
    InMemorySaaSTenantRepository,
    InMemoryShardPlacementAdapter,
)
from identity.testing import FakeIdentityProviderAdmin

_NOW = datetime(2026, 12, 18, 15, 0, tzinfo=UTC)


@pytest.mark.unit
async def test_dedicated_cell_promotion_enforces_write_fence() -> None:
    tenants = InMemorySaaSTenantRepository()
    promotions = InMemoryCellPromotionRepository()
    placement = InMemoryShardPlacementAdapter()
    idem = InMemoryIdempotencyRepository()
    idp = FakeIdentityProviderAdmin()
    invalidated: list[str] = []

    current_time = [_NOW]
    tenant = (
        await ProvisionTenantUseCase(
            tenants=tenants, idempotency=idem, idp_admin=idp, clock=lambda: current_time[0]
        ).execute(ProvisionTenantCommand(name="Promo Co", idempotency_key="promo-1"))
    ).unwrap()
    await placement.bind_tenant_to_shard(
        tenant_id=tenant.tenant_id,
        app_slug="sample_saas",
        root_org_unit_id=tenant.root_org_unit_id,
        shard_id="shard-pool-1",
    )

    plan_uc = PlanDedicatedCellPromotionUseCase(
        tenants=tenants,
        promotions=promotions,
        shard_placement=placement,
        cache_invalidator=invalidated.append,
        clock=lambda: current_time[0],
    )
    plan_res = await plan_uc.execute(
        PlanDedicatedCellPromotionCommand(
            tenant_id=tenant.tenant_id,
            target_cell_name="cell-promo-co",
            resolver_ttl_seconds=300,
        )
    )
    assert plan_res.is_ok
    plan = plan_res.unwrap()
    assert plan.state is PromotionState.EXPORT_READY
    assert invalidated == [tenant.tenant_id]
    assert placement.bindings[(tenant.tenant_id, "sample_saas")][1:] == (
        TenantRoutingStatus.EXPORTING,
        ShardState.WRITE_FENCED,
    )

    dup = await plan_uc.execute(
        PlanDedicatedCellPromotionCommand(
            tenant_id=tenant.tenant_id,
            target_cell_name="cell-promo-co-2",
        )
    )
    assert dup.is_err
    assert dup.unwrap_err().code == "PROMOTION_ALREADY_EXISTS"

    fin_uc = FinalizeDedicatedCellPromotionUseCase(
        tenants=tenants,
        promotions=promotions,
        shard_placement=placement,
        clock=lambda: current_time[0],
    )
    early = await fin_uc.execute(FinalizeDedicatedCellPromotionCommand(tenant_id=tenant.tenant_id))
    assert early.is_err
    assert early.unwrap_err().code == "PROMOTION_DRAIN_WINDOW_ACTIVE"

    current_time[0] = _NOW + timedelta(seconds=301)
    done = await fin_uc.execute(FinalizeDedicatedCellPromotionCommand(tenant_id=tenant.tenant_id))
    assert done.is_ok
    assert done.unwrap().state is PromotionState.COMPLETED
    assert placement.bindings[(tenant.tenant_id, "sample_saas")][1:] == (
        TenantRoutingStatus.SUSPENDED,
        ShardState.INACTIVE,
    )
    reloaded_tenant = await tenants.get_by_id(tenant.tenant_id)
    assert reloaded_tenant is not None
    assert reloaded_tenant.lifecycle_status is TenantLifecycleStatus.SUSPENDED
