"""Unit tests for tenant user invite compensation & shared-realm suspension safety."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from control_plane.application import (
    InviteTenantUserCommand,
    InviteTenantUserUseCase,
    ProvisionTenantCommand,
    ProvisionTenantUseCase,
    RemoveTenantUserCommand,
    RemoveTenantUserUseCase,
    ToggleTenantUserStatusCommand,
    ToggleTenantUserStatusUseCase,
)
from control_plane.testing import (
    FailNextMembershipRepository,
    InMemoryControlPlaneUnitOfWork,
    InMemoryIdempotencyRepository,
    InMemoryMembershipRepository,
    InMemorySaaSTenantRepository,
)
from identity.domain import UserAccountStatus
from identity.testing import (
    FakeIdentityProviderAdmin,
    InMemoryExternalIdentityRepository,
    InMemoryUserDirectoryRepository,
)

_NOW = datetime(2026, 12, 18, 14, 0, tzinfo=UTC)


@pytest.mark.unit
async def test_invite_user_compensates_casdoor_rolls_back_db_failure() -> None:
    tenants = InMemorySaaSTenantRepository()
    idem = InMemoryIdempotencyRepository()
    users = InMemoryUserDirectoryRepository()
    ext = InMemoryExternalIdentityRepository()
    memberships = FailNextMembershipRepository(fail_once=True)
    uow = InMemoryControlPlaneUnitOfWork(
        tenants=tenants,
        memberships=memberships,
        idempotency=idem,
        users=users,
        external_identities=ext,
    )
    idp = FakeIdentityProviderAdmin()

    tenant = (
        await ProvisionTenantUseCase(
            tenants=tenants, idempotency=idem, idp_admin=idp, clock=lambda: _NOW
        ).execute(ProvisionTenantCommand(name="Alpha", idempotency_key="prov-alpha"))
    ).unwrap()

    invite_uc = InviteTenantUserUseCase(
        tenants=tenants, idempotency=idem, uow=uow, idp_admin=idp, clock=lambda: _NOW
    )
    failed = await invite_uc.execute(
        InviteTenantUserCommand(
            tenant_id=tenant.tenant_id,
            email="dev@alpha.test",
            display_name="Dev",
            role_code="ops_operator",
            idempotency_key="inv-1",
        )
    )
    assert failed.is_err
    assert failed.unwrap_err().code == "SIMULATED_DB_FAILURE"
    assert len(idp.deleted_subjects) == 1
    assert len(idp.users) == 0
    # Atomic UoW rollback leaves ZERO orphan user or external identity link!
    assert await users.find_by_email("dev@alpha.test") is None
    assert ext.links == []


@pytest.mark.unit
async def test_shared_realm_user_isolation_protects_multi_tenant_identity() -> None:
    tenants = InMemorySaaSTenantRepository()
    idem = InMemoryIdempotencyRepository()
    users = InMemoryUserDirectoryRepository()
    ext = InMemoryExternalIdentityRepository()
    memberships = InMemoryMembershipRepository()
    uow = InMemoryControlPlaneUnitOfWork(
        tenants=tenants,
        memberships=memberships,
        idempotency=idem,
        users=users,
        external_identities=ext,
    )
    idp = FakeIdentityProviderAdmin()

    prov = ProvisionTenantUseCase(
        tenants=tenants, idempotency=idem, idp_admin=idp, clock=lambda: _NOW
    )
    t_a = (
        await prov.execute(ProvisionTenantCommand(name="Pooled A", idempotency_key="pa"))
    ).unwrap()
    t_b = (
        await prov.execute(ProvisionTenantCommand(name="Pooled B", idempotency_key="pb"))
    ).unwrap()

    invite = InviteTenantUserUseCase(
        tenants=tenants, idempotency=idem, uow=uow, idp_admin=idp, clock=lambda: _NOW
    )
    res_a = (
        await invite.execute(
            InviteTenantUserCommand(
                tenant_id=t_a.tenant_id,
                email="shared@consultant.io",
                display_name="Shared User",
                role_code="ops_viewer",
                idempotency_key="ia",
            )
        )
    ).unwrap()
    res_b = (
        await invite.execute(
            InviteTenantUserCommand(
                tenant_id=t_b.tenant_id,
                email="shared@consultant.io",
                display_name="Shared User",
                role_code="ops_viewer",
                idempotency_key="ib",
            )
        )
    ).unwrap()
    assert res_a.user_id == res_b.user_id
    assert len(idp.users) == 1

    toggle = ToggleTenantUserStatusUseCase(
        tenants=tenants,
        users=users,
        memberships=memberships,
        external_identities=ext,
        idp_admin=idp,
        clock=lambda: _NOW,
    )
    # Suspend in Tenant A only: user still active in Tenant B so Casdoor stays ACTIVE.
    assert (
        await toggle.execute(
            ToggleTenantUserStatusCommand(
                tenant_id=t_a.tenant_id, user_id=res_a.user_id, active=False
            )
        )
    ).is_ok
    assert idp.active_mutations == []

    # Global user suspension blocks tenant membership re-activation.
    global_user = await users.get_by_id(res_a.user_id)
    assert global_user is not None
    assert global_user.set_status(UserAccountStatus.SUSPENDED, now_utc=_NOW).is_ok
    assert (await users.save(global_user)).is_ok
    blocked = await toggle.execute(
        ToggleTenantUserStatusCommand(tenant_id=t_a.tenant_id, user_id=res_a.user_id, active=True)
    )
    assert blocked.is_err
    assert blocked.unwrap_err().code == "USER_GLOBALLY_SUSPENDED"

    # Remove from Tenant B: 0 active memberships left -> IdP deleted BEFORE DB row deletion.
    remove = RemoveTenantUserUseCase(
        tenants=tenants, memberships=memberships, external_identities=ext, idp_admin=idp
    )
    idp.fail_next_delete_user = True
    failed_del = await remove.execute(
        RemoveTenantUserCommand(tenant_id=t_b.tenant_id, user_id=res_b.user_id)
    )
    assert failed_del.is_err
    assert (
        await memberships.get_for_user_and_tenant(tenant_id=t_b.tenant_id, user_id=res_b.user_id)
        is not None
    )

    assert (
        await remove.execute(
            RemoveTenantUserCommand(tenant_id=t_b.tenant_id, user_id=res_b.user_id)
        )
    ).is_ok
    assert len(idp.deleted_subjects) == 1
