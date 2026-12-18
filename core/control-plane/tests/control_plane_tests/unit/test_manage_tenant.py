"""Unit tests for tenant lifecycle management (status, rename, delete)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from control_plane.application import (
    DeleteTenantCommand,
    DeleteTenantUseCase,
    ProvisionTenantCommand,
    ProvisionTenantUseCase,
    ToggleTenantStatusCommand,
    ToggleTenantStatusUseCase,
    UpdateTenantNameCommand,
    UpdateTenantNameUseCase,
)
from control_plane.domain import ShardState, TenantRoutingStatus
from control_plane.testing import (
    InMemoryIdempotencyRepository,
    InMemorySaaSTenantRepository,
    InMemoryShardPlacementAdapter,
)
from identity.testing import FakeIdentityProviderAdmin

_NOW = datetime(2026, 12, 18, 14, 0, tzinfo=UTC)


@pytest.mark.unit
async def test_tenant_status_rename_delete_lifecycle() -> None:
    tenants = InMemorySaaSTenantRepository()
    idem = InMemoryIdempotencyRepository()
    idp = FakeIdentityProviderAdmin()
    placement = InMemoryShardPlacementAdapter()

    tenant = (
        await ProvisionTenantUseCase(
            tenants=tenants, idempotency=idem, idp_admin=idp, clock=lambda: _NOW
        ).execute(ProvisionTenantCommand(name="Pooled A", idempotency_key="pa"))
    ).unwrap()
    await placement.bind_tenant_to_shard(
        tenant_id=tenant.tenant_id,
        app_slug="sample_saas",
        root_org_unit_id=tenant.root_org_unit_id,
        shard_id="shard-pool-1",
    )

    assert (
        await ToggleTenantStatusUseCase(
            tenants=tenants, shard_placement=placement, clock=lambda: _NOW
        ).execute(ToggleTenantStatusCommand(tenant_id=tenant.tenant_id, active=False))
    ).is_ok
    assert placement.bindings[(tenant.tenant_id, "sample_saas")][1] is TenantRoutingStatus.SUSPENDED

    assert (
        await UpdateTenantNameUseCase(tenants=tenants, clock=lambda: _NOW).execute(
            UpdateTenantNameCommand(tenant_id=tenant.tenant_id, name="Pooled A Renamed")
        )
    ).unwrap().name == "Pooled A Renamed"

    missing_del = await DeleteTenantUseCase(tenants=tenants, shard_placement=placement).execute(
        DeleteTenantCommand(tenant_id="tnt_missing")
    )
    assert missing_del.is_err
    assert missing_del.unwrap_err().code == "TENANT_NOT_FOUND"

    assert (
        await DeleteTenantUseCase(tenants=tenants, shard_placement=placement).execute(
            DeleteTenantCommand(tenant_id=tenant.tenant_id)
        )
    ).is_ok
    assert placement.bindings[(tenant.tenant_id, "sample_saas")][2] is ShardState.INACTIVE
