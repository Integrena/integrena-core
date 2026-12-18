"""Idempotent, non-transactional Tenant Provisioning Saga Use Case."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

import structlog

from control_plane.application._idempotency_helpers import (
    check_idempotency,
    compute_payload_sha256,
)
from control_plane.application._tenant_serialization import deserialize_tenant, serialize_tenant
from control_plane.domain import (
    CONTROL_IDEMPOTENCY_SCOPE,
    ControlPlaneIdPrefix,
    IdempotencyRecord,
    PlanTier,
    SaaSTenant,
    TenantLifecycleStatus,
    candidate_slugs,
)
from control_plane.ports import IdempotencyRepositoryPort, SaaSTenantRepositoryPort
from identity.domain import EnterpriseSsoConfig
from identity.ports import IdentityProviderAdminPort
from seedwork import DomainError, Result, ValidationError, generate_id, normalize_optional_utc

logger = structlog.get_logger(__name__)


def _utc_clock() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class ProvisionTenantCommand:
    """Co-located CQRS command provisioning a SaaS tenant (pooled or isolated Enterprise realm)."""

    name: str
    idempotency_key: str
    plan_tier: PlanTier = PlanTier.FREE
    slug: str | None = None
    provision_dedicated_realm: bool = False
    sso_config: EnterpriseSsoConfig | None = None


class ProvisionTenantUseCase:
    """Two-phase non-transactional saga: Short Tx1 reserve -> HTTP Casdoor -> Short Tx2 activate."""

    _OP_NAME = "provision_tenant"

    def __init__(
        self,
        *,
        tenants: SaaSTenantRepositoryPort,
        idempotency: IdempotencyRepositoryPort,
        idp_admin: IdentityProviderAdminPort,
        clock: Callable[[], datetime] = _utc_clock,
    ) -> None:
        self._tenants = tenants
        self._idempotency = idempotency
        self._idp_admin = idp_admin
        self._clock = clock

    async def execute(self, command: ProvisionTenantCommand) -> Result[SaaSTenant, DomainError]:
        clean_name = command.name.strip()
        clean_key = command.idempotency_key.strip()
        if not clean_name or not clean_key:
            return Result.fail(
                ValidationError(
                    code="INVALID_PROVISION_REQUEST",
                    message="Tenant name and X-Idempotency-Key are required.",
                )
            )
        if command.sso_config is not None and command.plan_tier is not PlanTier.ENTERPRISE:
            return Result.fail(
                ValidationError(
                    code="SSO_REQUIRES_ENTERPRISE_TIER",
                    message="Custom Enterprise SSO realms are available on the Enterprise plan.",
                )
            )

        req_hash = compute_payload_sha256(
            {
                "name": clean_name,
                "slug": (command.slug or "").strip().lower(),
                "plan_tier": command.plan_tier.value,
                "dedicated_realm": command.provision_dedicated_realm,
                "sso_protocol": command.sso_config.protocol.value if command.sso_config else "",
                "sso_issuer_url": command.sso_config.issuer_url or "" if command.sso_config else "",
                "sso_client_id": command.sso_config.client_id or "" if command.sso_config else "",
                "sso_metadata_url": (
                    command.sso_config.metadata_url or "" if command.sso_config else ""
                ),
            }
        )
        idem_res = await check_idempotency(
            self._idempotency,
            scope_key=CONTROL_IDEMPOTENCY_SCOPE,
            operation=self._OP_NAME,
            idempotency_key=clean_key,
            request_sha256=req_hash,
        )
        if idem_res.is_err:
            return Result.fail(idem_res.unwrap_err())
        replay = idem_res.unwrap()
        if replay is not None:
            return Result.ok(deserialize_tenant(replay.response_json))

        now_res = normalize_optional_utc(self._clock(), field_name="clock")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now_utc = now_res.unwrap()

        resolved_slug = await self._resolve_slug(command.slug or clean_name)
        tenant_id = generate_id(ControlPlaneIdPrefix.TENANT.value)
        reserved = SaaSTenant(
            tenant_id=tenant_id,
            name=clean_name,
            slug=resolved_slug,
            plan_tier=command.plan_tier,
            root_org_unit_id=f"org_{tenant_id}",
            lifecycle_status=TenantLifecycleStatus.PROVISIONING,
            idp_issuer=None,
            idp_realm_name=None,
            created_at_utc=now_utc,
            updated_at_utc=now_utc,
        )
        save_res = await self._tenants.save(reserved)
        if save_res.is_err:
            return Result.fail(save_res.unwrap_err())

        # Step 2: External IdP HTTP strictly OUTSIDE database transaction bounds.
        idp_issuer: str | None = None
        idp_realm: str | None = None
        if command.provision_dedicated_realm or command.sso_config is not None:
            realm_res = await self._idp_admin.provision_dedicated_enterprise_realm(
                slug=resolved_slug,
                display_name=clean_name,
                sso_config=command.sso_config,
            )
            if realm_res.is_err:
                await self._mark_failed(reserved)
                return Result.fail(realm_res.unwrap_err())
            realm_ref = realm_res.unwrap()
            idp_issuer = realm_ref.idp_issuer
            idp_realm = realm_ref.realm_name

        done_ts_res = normalize_optional_utc(self._clock(), field_name="clock")
        if done_ts_res.is_err:
            await self._mark_failed(reserved)
            return Result.fail(done_ts_res.unwrap_err())
        done_utc = done_ts_res.unwrap()
        active_tenant = SaaSTenant(
            tenant_id=reserved.tenant_id,
            name=reserved.name,
            slug=reserved.slug,
            plan_tier=reserved.plan_tier,
            root_org_unit_id=reserved.root_org_unit_id,
            lifecycle_status=TenantLifecycleStatus.ACTIVE,
            idp_issuer=idp_issuer,
            idp_realm_name=idp_realm,
            created_at_utc=reserved.created_at_utc,
            updated_at_utc=done_utc,
        )
        act_res = await self._tenants.save(active_tenant)
        if act_res.is_err:
            return Result.fail(act_res.unwrap_err())
        saved = act_res.unwrap()

        idem_save = await self._idempotency.save(
            IdempotencyRecord(
                scope_key=CONTROL_IDEMPOTENCY_SCOPE,
                operation=self._OP_NAME,
                idempotency_key=clean_key,
                request_payload_sha256=req_hash,
                response_json=serialize_tenant(saved),
                created_at_utc=done_utc,
            )
        )
        if idem_save.is_err:
            return Result.fail(idem_save.unwrap_err())
        logger.info("tenant_provisioned", tenant_id=saved.tenant_id, slug=saved.slug)
        return Result.ok(saved)

    async def _resolve_slug(self, source: str) -> str:
        candidates = candidate_slugs(source)
        for cand in candidates:
            if await self._tenants.find_by_slug(cand) is None:
                return cand
        return candidates[-1]

    async def _mark_failed(self, reserved: SaaSTenant) -> None:
        fail_ts_res = normalize_optional_utc(self._clock(), field_name="clock")
        fail_utc = fail_ts_res.unwrap() if fail_ts_res.is_ok else reserved.created_at_utc
        res = await self._tenants.save(
            SaaSTenant(
                tenant_id=reserved.tenant_id,
                name=reserved.name,
                slug=reserved.slug,
                plan_tier=reserved.plan_tier,
                root_org_unit_id=reserved.root_org_unit_id,
                lifecycle_status=TenantLifecycleStatus.FAILED,
                idp_issuer=None,
                idp_realm_name=None,
                created_at_utc=reserved.created_at_utc,
                updated_at_utc=fail_utc,
            )
        )
        if res.is_err:
            logger.error(
                "tenant_provision_mark_failed_error",
                tenant_id=reserved.tenant_id,
                code=res.unwrap_err().code,
            )


__all__ = ["ProvisionTenantCommand", "ProvisionTenantUseCase"]
