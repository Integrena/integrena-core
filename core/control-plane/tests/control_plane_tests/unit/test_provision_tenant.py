"""Unit tests for idempotent, non-transactional Tenant Provisioning Saga."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from control_plane.application import ProvisionTenantCommand, ProvisionTenantUseCase
from control_plane.domain import PlanTier, TenantLifecycleStatus
from control_plane.testing import InMemoryIdempotencyRepository, InMemorySaaSTenantRepository
from identity.domain import EnterpriseSsoConfig, SsoProviderKind
from identity.testing import FakeIdentityProviderAdmin

_NOW = datetime(2026, 12, 18, 14, 0, tzinfo=UTC)


@pytest.mark.unit
async def test_provision_tenant_saga_idempotency_compensation() -> None:
    tenants = InMemorySaaSTenantRepository()
    idem = InMemoryIdempotencyRepository()
    idp = FakeIdentityProviderAdmin()
    uc = ProvisionTenantUseCase(
        tenants=tenants, idempotency=idem, idp_admin=idp, clock=lambda: _NOW
    )

    sso_rejected = await uc.execute(
        ProvisionTenantCommand(
            name="Free SSO",
            plan_tier=PlanTier.FREE,
            idempotency_key="k1",
            sso_config=EnterpriseSsoConfig(protocol=SsoProviderKind.OIDC),
        )
    )
    assert sso_rejected.is_err
    assert sso_rejected.unwrap_err().code == "SSO_REQUIRES_ENTERPRISE_TIER"

    idp.fail_next_realm = True
    failed_ent = await uc.execute(
        ProvisionTenantCommand(
            name="Acme Enterprise",
            plan_tier=PlanTier.ENTERPRISE,
            idempotency_key="k-ent-fail",
            provision_dedicated_realm=True,
        )
    )
    assert failed_ent.is_err
    saved_rows = await tenants.list_all()
    assert len(saved_rows) == 1
    assert saved_rows[0].lifecycle_status is TenantLifecycleStatus.FAILED

    created = await uc.execute(
        ProvisionTenantCommand(
            name="Acme Enterprise",
            plan_tier=PlanTier.ENTERPRISE,
            idempotency_key="k-ent-ok",
            provision_dedicated_realm=True,
            sso_config=EnterpriseSsoConfig(
                protocol=SsoProviderKind.OIDC,
                issuer_url="https://login.acme.test",
                client_id="cid-1",
            ),
        )
    )
    assert created.is_ok
    t = created.unwrap()
    assert t.lifecycle_status is TenantLifecycleStatus.ACTIVE
    assert t.idp_realm_name == "org_acme-enterprise-2"

    replay = await uc.execute(
        ProvisionTenantCommand(
            name="Acme Enterprise",
            plan_tier=PlanTier.ENTERPRISE,
            idempotency_key="k-ent-ok",
            provision_dedicated_realm=True,
            sso_config=EnterpriseSsoConfig(
                protocol=SsoProviderKind.OIDC,
                issuer_url="https://login.acme.test",
                client_id="cid-1",
            ),
        )
    )
    assert replay.is_ok
    assert replay.unwrap().tenant_id == t.tenant_id

    sso_mismatch = await uc.execute(
        ProvisionTenantCommand(
            name="Acme Enterprise",
            plan_tier=PlanTier.ENTERPRISE,
            idempotency_key="k-ent-ok",
            provision_dedicated_realm=True,
            sso_config=EnterpriseSsoConfig(
                protocol=SsoProviderKind.OIDC,
                issuer_url="https://login.other.test",
                client_id="cid-2",
            ),
        )
    )
    assert sso_mismatch.is_err
    assert sso_mismatch.unwrap_err().code == "IDEMPOTENCY_KEY_PAYLOAD_MISMATCH"
