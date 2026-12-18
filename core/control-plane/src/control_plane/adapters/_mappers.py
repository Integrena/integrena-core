"""Explicit SQLAlchemy Data Mappers and session-scoped helpers (zero reflection)."""

from __future__ import annotations

from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from control_plane.adapters.models import (
    ControlAppRecord,
    ControlAppSubscriptionRecord,
    ControlCellPromotionRecord,
    ControlIdempotencyKeyRecord,
    ControlSaasTenantRecord,
    ControlTenantMembershipRecord,
)
from control_plane.domain import (
    AppSubscription,
    DedicatedCellExportPlan,
    IdempotencyRecord,
    PlanTier,
    PromotionState,
    SaasAppSpec,
    SaaSTenant,
    SubscriptionStatus,
    TenantLifecycleStatus,
    TenantMembership,
)
from database import DuplicateEntityError, intercept_db_errors
from seedwork import ConflictError, DomainError, NotFoundError, Result


def app_to_domain(row: ControlAppRecord) -> SaasAppSpec:
    return SaasAppSpec(
        app_slug=row.app_slug,
        display_name=row.display_name,
        is_active=row.is_active,
        dedicated_only=row.dedicated_only,
    )


def tenant_to_domain(row: ControlSaasTenantRecord) -> SaaSTenant:
    return SaaSTenant(
        tenant_id=row.tenant_id,
        name=row.name,
        slug=row.slug,
        plan_tier=PlanTier(row.plan_tier),
        root_org_unit_id=row.root_org_unit_id,
        lifecycle_status=TenantLifecycleStatus(row.lifecycle_status),
        idp_issuer=row.idp_issuer,
        idp_realm_name=row.idp_realm_name,
        created_at_utc=row.created_at_utc,
        updated_at_utc=row.updated_at_utc,
    )


def sub_to_domain(row: ControlAppSubscriptionRecord) -> AppSubscription:
    return AppSubscription(
        id=row.id,
        tenant_id=row.tenant_id,
        app_slug=row.app_slug,
        plan_tier=PlanTier(row.plan_tier),
        shard_id=row.shard_id,
        status=SubscriptionStatus(row.status),
        created_at_utc=row.created_at_utc,
        updated_at_utc=row.updated_at_utc,
    )


def member_to_domain(row: ControlTenantMembershipRecord) -> TenantMembership:
    return TenantMembership(
        id=row.id,
        tenant_id=row.tenant_id,
        user_id=row.user_id,
        role_code=row.role_code,
        is_active=row.is_active,
        created_at_utc=row.created_at_utc,
        updated_at_utc=row.updated_at_utc,
    )


def idem_to_domain(row: ControlIdempotencyKeyRecord) -> IdempotencyRecord:
    return IdempotencyRecord(
        scope_key=row.scope_key,
        operation=row.operation,
        idempotency_key=row.idempotency_key,
        request_payload_sha256=row.request_payload_sha256,
        response_json=row.response_json,
        created_at_utc=row.created_at_utc,
    )


def promotion_to_domain(row: ControlCellPromotionRecord) -> DedicatedCellExportPlan:
    return DedicatedCellExportPlan(
        id=row.id,
        tenant_id=row.tenant_id,
        target_cell_name=row.target_cell_name,
        state=PromotionState(row.state),
        cutover_earliest_at_utc=row.cutover_earliest_at_utc,
        created_at_utc=row.created_at_utc,
        updated_at_utc=row.updated_at_utc,
    )


async def save_tenant_in_session(
    session: AsyncSession, tenant: SaaSTenant
) -> Result[SaaSTenant, DomainError]:
    try:
        async with intercept_db_errors():
            existing = await session.get(ControlSaasTenantRecord, tenant.tenant_id)
            if existing is None:
                session.add(
                    ControlSaasTenantRecord(
                        tenant_id=tenant.tenant_id,
                        name=tenant.name,
                        slug=tenant.slug,
                        plan_tier=tenant.plan_tier.value,
                        root_org_unit_id=tenant.root_org_unit_id,
                        lifecycle_status=tenant.lifecycle_status.value,
                        idp_issuer=tenant.idp_issuer,
                        idp_realm_name=tenant.idp_realm_name,
                        created_at_utc=tenant.created_at_utc,
                        updated_at_utc=tenant.updated_at_utc,
                    )
                )
            else:
                existing.name = tenant.name
                existing.slug = tenant.slug
                existing.plan_tier = tenant.plan_tier.value
                existing.lifecycle_status = tenant.lifecycle_status.value
                existing.idp_issuer = tenant.idp_issuer
                existing.idp_realm_name = tenant.idp_realm_name
                existing.updated_at_utc = tenant.updated_at_utc
            await session.flush()
    except DuplicateEntityError as exc:
        return Result.fail(ConflictError(code="TENANT_SLUG_CONFLICT", message=str(exc)))
    return Result.ok(tenant)


async def delete_tenant_in_session(
    session: AsyncSession, tenant_id: str
) -> Result[None, DomainError]:
    stmt = (
        delete(ControlSaasTenantRecord)
        .where(ControlSaasTenantRecord.tenant_id == tenant_id.strip())
        .returning(ControlSaasTenantRecord.tenant_id)
    )
    deleted = (await session.execute(stmt)).scalar_one_or_none()
    if deleted is None:
        return Result.fail(
            NotFoundError(code="TENANT_NOT_FOUND", message=f"Tenant '{tenant_id}' not found.")
        )
    return Result.ok(None)


async def save_subscription_in_session(
    session: AsyncSession, subscription: AppSubscription
) -> Result[AppSubscription, DomainError]:
    try:
        async with intercept_db_errors():
            existing = await session.get(ControlAppSubscriptionRecord, subscription.id)
            if existing is None:
                session.add(
                    ControlAppSubscriptionRecord(
                        id=subscription.id,
                        tenant_id=subscription.tenant_id,
                        app_slug=subscription.app_slug,
                        plan_tier=subscription.plan_tier.value,
                        shard_id=subscription.shard_id,
                        status=subscription.status.value,
                        created_at_utc=subscription.created_at_utc,
                        updated_at_utc=subscription.updated_at_utc,
                    )
                )
            else:
                existing.plan_tier = subscription.plan_tier.value
                existing.shard_id = subscription.shard_id
                existing.status = subscription.status.value
                existing.updated_at_utc = subscription.updated_at_utc
            await session.flush()
    except DuplicateEntityError as exc:
        return Result.fail(ConflictError(code="SUBSCRIPTION_CONFLICT", message=str(exc)))
    return Result.ok(subscription)


async def save_membership_in_session(
    session: AsyncSession, membership: TenantMembership
) -> Result[TenantMembership, DomainError]:
    try:
        async with intercept_db_errors():
            existing = await session.get(ControlTenantMembershipRecord, membership.id)
            if existing is None:
                session.add(
                    ControlTenantMembershipRecord(
                        id=membership.id,
                        tenant_id=membership.tenant_id,
                        user_id=membership.user_id,
                        role_code=membership.role_code,
                        is_active=membership.is_active,
                        created_at_utc=membership.created_at_utc,
                        updated_at_utc=membership.updated_at_utc,
                    )
                )
            else:
                existing.role_code = membership.role_code
                existing.is_active = membership.is_active
                existing.updated_at_utc = membership.updated_at_utc
            await session.flush()
    except DuplicateEntityError as exc:
        return Result.fail(ConflictError(code="MEMBERSHIP_CONFLICT", message=str(exc)))
    return Result.ok(membership)


async def delete_membership_in_session(
    session: AsyncSession, *, tenant_id: str, user_id: str
) -> Result[None, DomainError]:
    stmt = (
        delete(ControlTenantMembershipRecord)
        .where(
            ControlTenantMembershipRecord.tenant_id == tenant_id.strip(),
            ControlTenantMembershipRecord.user_id == user_id.strip(),
        )
        .returning(ControlTenantMembershipRecord.id)
    )
    deleted = (await session.execute(stmt)).scalar_one_or_none()
    if deleted is None:
        return Result.fail(
            NotFoundError(
                code="MEMBERSHIP_NOT_FOUND",
                message=f"User '{user_id}' has no membership in tenant '{tenant_id}'.",
            )
        )
    return Result.ok(None)


async def count_active_memberships_in_session(session: AsyncSession, user_id: str) -> int:
    stmt = (
        select(func.count())
        .select_from(ControlTenantMembershipRecord)
        .where(
            ControlTenantMembershipRecord.user_id == user_id.strip(),
            ControlTenantMembershipRecord.is_active.is_(True),
        )
    )
    return int((await session.execute(stmt)).scalar_one())


async def save_idempotency_in_session(
    session: AsyncSession, record: IdempotencyRecord
) -> Result[IdempotencyRecord, DomainError]:
    try:
        async with intercept_db_errors():
            existing = await session.get(
                ControlIdempotencyKeyRecord,
                (record.scope_key, record.operation, record.idempotency_key),
            )
            if existing is None:
                session.add(
                    ControlIdempotencyKeyRecord(
                        scope_key=record.scope_key,
                        operation=record.operation,
                        idempotency_key=record.idempotency_key,
                        request_payload_sha256=record.request_payload_sha256,
                        response_json=record.response_json,
                        created_at_utc=record.created_at_utc,
                    )
                )
            await session.flush()
    except DuplicateEntityError as exc:
        return Result.fail(ConflictError(code="IDEMPOTENCY_CONFLICT", message=str(exc)))
    return Result.ok(record)


async def save_promotion_in_session(
    session: AsyncSession, plan: DedicatedCellExportPlan
) -> Result[DedicatedCellExportPlan, DomainError]:
    try:
        async with intercept_db_errors():
            existing = await session.get(ControlCellPromotionRecord, plan.id)
            if existing is None:
                session.add(
                    ControlCellPromotionRecord(
                        id=plan.id,
                        tenant_id=plan.tenant_id,
                        target_cell_name=plan.target_cell_name,
                        state=plan.state.value,
                        cutover_earliest_at_utc=plan.cutover_earliest_at_utc,
                        created_at_utc=plan.created_at_utc,
                        updated_at_utc=plan.updated_at_utc,
                    )
                )
            else:
                existing.state = plan.state.value
                existing.cutover_earliest_at_utc = plan.cutover_earliest_at_utc
                existing.updated_at_utc = plan.updated_at_utc
            await session.flush()
    except DuplicateEntityError as exc:
        return Result.fail(ConflictError(code="PROMOTION_CONFLICT", message=str(exc)))
    return Result.ok(plan)
