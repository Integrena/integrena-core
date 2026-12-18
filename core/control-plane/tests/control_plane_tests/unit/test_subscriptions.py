"""Unit tests for hybrid pooled vs Enterprise subscriptions and entitlements."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from control_plane.application import (
    ProvisionTenantCommand,
    ProvisionTenantUseCase,
    QueryEntitlementsUseCase,
    SubscribeAppCommand,
    SubscribeAppUseCase,
    UnsubscribeAppCommand,
    UnsubscribeAppUseCase,
)
from control_plane.domain import (
    PlanTier,
    SaasAppSpec,
    ShardPlacementStrategy,
    ShardState,
    SubscriptionStatus,
)
from control_plane.testing import (
    InMemoryAppCatalogRepository,
    InMemoryAppSubscriptionRepository,
    InMemoryIdempotencyRepository,
    InMemorySaaSTenantRepository,
    InMemoryShardPlacementAdapter,
)
from identity.testing import FakeIdentityProviderAdmin

_NOW = datetime(2026, 12, 18, 15, 0, tzinfo=UTC)


@pytest.mark.unit
async def test_hybrid_pooled_vs_enterprise_dedicated_placement() -> None:
    apps = InMemoryAppCatalogRepository()
    await apps.save(SaasAppSpec(app_slug="sample_saas", display_name="Sample SaaS"))
    await apps.save(
        SaasAppSpec(app_slug="grid_ent", display_name="Enterprise Only", dedicated_only=True)
    )
    tenants = InMemorySaaSTenantRepository()
    subs = InMemoryAppSubscriptionRepository()
    idem = InMemoryIdempotencyRepository()
    placement = InMemoryShardPlacementAdapter()
    idp = FakeIdentityProviderAdmin()

    for sid, strategy in (
        ("shard-pool-1", ShardPlacementStrategy.VIRTUAL_BUCKET),
        ("shard-pool-2", ShardPlacementStrategy.VIRTUAL_BUCKET),
        ("shard-ent-dedicated", ShardPlacementStrategy.TENANT_REGISTRY),
    ):
        await placement.register_shard(
            shard_id=sid,
            shard_name=sid,
            writer_dsn=f"postgresql+asyncpg://u:p@h/{sid}",
            reader_dsn=f"postgresql+asyncpg://u:p@h/{sid}",
            routing_strategy=strategy,
            status=ShardState.ACTIVE,
        )

    prov = ProvisionTenantUseCase(
        tenants=tenants, idempotency=idem, idp_admin=idp, clock=lambda: _NOW
    )
    free_t = (
        await prov.execute(ProvisionTenantCommand(name="Free Org", idempotency_key="f1"))
    ).unwrap()
    ent_t = (
        await prov.execute(
            ProvisionTenantCommand(
                name="Ent Org", plan_tier=PlanTier.ENTERPRISE, idempotency_key="e1"
            )
        )
    ).unwrap()

    sub_uc = SubscribeAppUseCase(
        apps=apps,
        tenants=tenants,
        subscriptions=subs,
        shard_placement=placement,
        clock=lambda: _NOW,
    )
    free_sub = (
        await sub_uc.execute(
            SubscribeAppCommand(
                tenant_id=free_t.tenant_id, app_slug="sample_saas", plan_tier=PlanTier.FREE
            )
        )
    ).unwrap()
    # VIRTUAL_BUCKET pooled shards stay strictly isolated from TENANT_REGISTRY dedicated shards!
    assert free_sub.shard_id in {"shard-pool-1", "shard-pool-2"}

    # Upgrading FREE -> STANDARD preserves the existing pooled shard_id cleanly.
    std_sub = (
        await sub_uc.execute(
            SubscribeAppCommand(
                tenant_id=free_t.tenant_id, app_slug="sample_saas", plan_tier=PlanTier.STANDARD
            )
        )
    ).unwrap()
    assert std_sub.shard_id == free_sub.shard_id

    missing_ded = await sub_uc.execute(
        SubscribeAppCommand(
            tenant_id=ent_t.tenant_id, app_slug="sample_saas", plan_tier=PlanTier.ENTERPRISE
        )
    )
    assert missing_ded.is_err
    assert missing_ded.unwrap_err().code == "DEDICATED_SHARD_REQUIRED"

    ent_sub = (
        await sub_uc.execute(
            SubscribeAppCommand(
                tenant_id=ent_t.tenant_id,
                app_slug="sample_saas",
                plan_tier=PlanTier.ENTERPRISE,
                dedicated_shard_id="shard-ent-dedicated",
            )
        )
    ).unwrap()
    assert ent_sub.shard_id == "shard-ent-dedicated"

    assert (
        await sub_uc.execute(
            SubscribeAppCommand(
                tenant_id=free_t.tenant_id, app_slug="grid_ent", plan_tier=PlanTier.STANDARD
            )
        )
    ).is_err

    entitlements = QueryEntitlementsUseCase(subscriptions=subs)
    assert await entitlements.is_app_enabled(tenant_id=free_t.tenant_id, app_slug="sample_saas")
    assert (
        await entitlements.get_plan_tier(tenant_id=ent_t.tenant_id, app_slug="sample_saas")
        is PlanTier.ENTERPRISE
    )
    assert await entitlements.get_enabled_app_slugs(free_t.tenant_id) == frozenset({"sample_saas"})

    unsub = await UnsubscribeAppUseCase(
        subscriptions=subs, shard_placement=placement, tenants=tenants, clock=lambda: _NOW
    ).execute(UnsubscribeAppCommand(tenant_id=free_t.tenant_id, app_slug="sample_saas"))
    assert unsub.is_ok
    assert unsub.unwrap().status is SubscriptionStatus.INACTIVE
    assert not await entitlements.is_app_enabled(tenant_id=free_t.tenant_id, app_slug="sample_saas")
