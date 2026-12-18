"""Unit tests for sharding manifests, overlay specs, API bundle, and worker bundle."""

from __future__ import annotations

from types import MappingProxyType

import pytest

from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode
from config import RuntimeSettings
from http_api import AuthenticatedOperator
from runtime.api import ApiTenancyContext
from runtime.worker import WorkerTenancyContext
from sharding.api_bundle.factory import build_api_tenancy_bundle
from sharding.manifest import build_control_migrations_manifest, build_tenancy_manifest
from sharding.migrations.tenant_overlay import (
    apply_module_tenant_overlays,
    enable_tenant_rls_on_table,
)
from sharding.migrations.tenant_overlay_specs import PLATFORM_TENANT_TABLES
from sharding.worker_bundle.factory import build_worker_tenancy_bundle
from storage.adapters import ObstoreObjectStorage


@pytest.mark.unit
def test_sharding_manifest_factories_resolve_cleanly() -> None:
    tenancy = build_tenancy_manifest()
    assert tenancy.name == "default"
    assert tenancy.module_overlay_factory is not None
    cp_manifest = build_control_migrations_manifest()
    assert cp_manifest.name == "sharding"
    assert cp_manifest.migrations_dir.is_dir()
    assert len(PLATFORM_TENANT_TABLES) == 20
    assert callable(apply_module_tenant_overlays)
    with pytest.raises(ValueError, match="identifier"):
        enable_tenant_rls_on_table("bad;drop")


@pytest.mark.unit
async def test_sharding_api_worker_bundles_lifecycle() -> None:
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_TENANCY_MODE": "multi_tenant",
            "INTEGRENA_DATABASE_URL": "postgresql+asyncpg://u:p@localhost:5432/cp",
            "INTEGRENA_CONTROL_PLANE_DATABASE_URL": "postgresql+asyncpg://u:p@localhost:5432/cp",
        }
    )
    storage = ObstoreObjectStorage.from_cell_config(
        scheme="memory",
        endpoint="memory://sharding-bundles-test",
        bucket="",
        allow_http=True,
    )
    api_bundle = build_api_tenancy_bundle(
        ApiTenancyContext(settings=settings, base_object_storage=storage)
    )
    assert api_bundle.db_provider is not None
    assert api_bundle.tenant_context_binder is not None
    assert api_bundle.ingress_tenant_binder is not None
    with (
        pytest.raises(PermissionError, match="MISSING_TENANT_CONTEXT"),
        api_bundle.tenant_context_binder(
            AuthenticatedOperator(
                subject="u1",
                org_unit_id="o1",
                actor_type=ActorType.HUMAN,
                decision=AuthzDecision(
                    effect=AuthzEffect.ALLOW,
                    reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
                ),
            )
        ),
    ):
        pass
    with api_bundle.tenant_context_binder(
        AuthenticatedOperator(
            subject="u1",
            org_unit_id="o1",
            tenant_id="t1",
            actor_type=ActorType.HUMAN,
            decision=AuthzDecision(
                effect=AuthzEffect.ALLOW,
                reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
            ),
        )
    ):
        pass
    assert api_bundle.ingress_tenant_binder is not None
    with api_bundle.ingress_tenant_binder("t1", "sample_saas"):
        pass
    for _label, closer in api_bundle.closers:
        await closer()

    worker_bundle = build_worker_tenancy_bundle(
        WorkerTenancyContext(settings=settings, base_object_storage=storage)
    )
    assert worker_bundle.db_provider is not None
    assert worker_bundle.bound_tenant_scope is not None
    with worker_bundle.bound_tenant_scope("t1"):
        pass
    for _label, closer in worker_bundle.closers:
        await closer()
    _ = MappingProxyType
