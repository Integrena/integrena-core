"""Non-transactional tenant user invitation use case with atomic DB UoW & IdP compensation."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

import structlog

from control_plane.application._idempotency_helpers import (
    check_idempotency,
    compute_payload_sha256,
)
from control_plane.domain import (
    ControlPlaneIdPrefix,
    IdempotencyRecord,
    SaaSTenant,
    TenantLifecycleStatus,
    TenantMembership,
)
from control_plane.ports import (
    ControlPlaneUnitOfWorkPort,
    IdempotencyRepositoryPort,
    SaaSTenantRepositoryPort,
)
from identity.domain import (
    DEFAULT_GLOBAL_ORGANIZATION,
    ExternalIdentityLink,
    UserIdentity,
    validate_email,
)
from identity.ports import IdentityProviderAdminPort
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
class InviteTenantUserCommand:
    """Invite or bind a user to a SaaS tenant with strict idempotency."""

    tenant_id: str
    email: str
    display_name: str
    role_code: str
    idempotency_key: str
    initial_password: str | None = None


@dataclass(frozen=True)
class InvitedUserResult:
    """Canonical directory user + tenant membership summary."""

    user_id: str
    tenant_id: str
    email: str
    role_code: str
    idp_realm_name: str
    idp_subject: str


class InviteTenantUserUseCase:
    """Non-transactional onboarding: short read -> HTTP Casdoor -> atomic DB UoW (+ comp)."""

    _OP_NAME = "invite_tenant_user"

    def __init__(
        self,
        *,
        tenants: SaaSTenantRepositoryPort,
        idempotency: IdempotencyRepositoryPort,
        uow: ControlPlaneUnitOfWorkPort,
        idp_admin: IdentityProviderAdminPort,
        clock: Callable[[], datetime] = _utc_clock,
    ) -> None:
        self._tenants = tenants
        self._idempotency = idempotency
        self._uow = uow
        self._idp_admin = idp_admin
        self._clock = clock

    async def execute(
        self, command: InviteTenantUserCommand
    ) -> Result[InvitedUserResult, DomainError]:
        email_res = validate_email(command.email)
        if email_res.is_err:
            return Result.fail(email_res.unwrap_err())
        clean_email = email_res.unwrap()
        clean_role = command.role_code.strip()
        clean_key = command.idempotency_key.strip()
        if not clean_role or not clean_key:
            return Result.fail(
                ValidationError(
                    code="INVALID_INVITE_REQUEST",
                    message="role_code and X-Idempotency-Key are required.",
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
                    message=f"Tenant '{tenant.tenant_id}' is '{tenant.lifecycle_status.value}'.",
                )
            )

        req_hash = compute_payload_sha256(
            {
                "tenant_id": tenant.tenant_id,
                "email": clean_email,
                "role_code": clean_role,
                "display_name": command.display_name.strip(),
            }
        )
        idem_res = await check_idempotency(
            self._idempotency,
            scope_key=tenant.tenant_id,
            operation=self._OP_NAME,
            idempotency_key=clean_key,
            request_sha256=req_hash,
        )
        if idem_res.is_err:
            return Result.fail(idem_res.unwrap_err())
        replay = idem_res.unwrap()
        if replay is not None:
            raw = json.loads(replay.response_json)
            return Result.ok(
                InvitedUserResult(
                    user_id=str(raw["user_id"]),
                    tenant_id=str(raw["tenant_id"]),
                    email=str(raw["email"]),
                    role_code=str(raw["role_code"]),
                    idp_realm_name=str(raw["idp_realm_name"]),
                    idp_subject=str(raw["idp_subject"]),
                )
            )

        # Step 2: External IdP HTTP strictly OUTSIDE database transaction bounds.
        target_realm = tenant.idp_realm_name or DEFAULT_GLOBAL_ORGANIZATION
        ext_res = await self._idp_admin.create_user(
            realm=target_realm,
            email=clean_email,
            display_name=command.display_name,
            initial_password=command.initial_password,
        )
        if ext_res.is_err:
            return Result.fail(ext_res.unwrap_err())
        ext_ref = ext_res.unwrap()

        # Step 3: Single atomic Control Plane DB UoW committing user + ext link + membership + idem.
        persisted = await self._persist_invited_user_atomic(
            tenant=tenant,
            email=clean_email,
            display_name=command.display_name,
            role_code=clean_role,
            idp_issuer=ext_ref.idp_issuer,
            idp_subject=ext_ref.idp_subject,
            idp_realm_name=ext_ref.idp_realm_name,
            idempotency_key=clean_key,
            request_sha256=req_hash,
        )
        if persisted.is_err:
            if ext_ref.created:
                comp_res = await self._idp_admin.delete_user(
                    realm=ext_ref.idp_realm_name, external_subject=ext_ref.idp_subject
                )
                if comp_res.is_err:
                    logger.error(
                        "invite_compensation_delete_failed",
                        realm=ext_ref.idp_realm_name,
                        subject=ext_ref.idp_subject,
                        code=comp_res.unwrap_err().code,
                    )
            return Result.fail(persisted.unwrap_err())
        return persisted

    async def _persist_invited_user_atomic(
        self,
        *,
        tenant: SaaSTenant,
        email: str,
        display_name: str,
        role_code: str,
        idp_issuer: str,
        idp_subject: str,
        idp_realm_name: str,
        idempotency_key: str,
        request_sha256: str,
    ) -> Result[InvitedUserResult, DomainError]:
        now_res = normalize_optional_utc(self._clock(), field_name="clock")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now_utc = now_res.unwrap()

        async with self._uow.begin() as tx:
            user = await tx.users.find_by_email(email)
            if user is None:
                user_res = UserIdentity.create(
                    email=email, display_name=display_name, now_utc=now_utc
                )
                if user_res.is_err:
                    return Result.fail(user_res.unwrap_err())
                saved_user_res = await tx.users.save(user_res.unwrap())
                if saved_user_res.is_err:
                    return Result.fail(saved_user_res.unwrap_err())
                user = saved_user_res.unwrap()

            existing_link = await tx.external_identities.find_by_issuer_and_subject(
                idp_issuer=idp_issuer, idp_subject=idp_subject
            )
            if existing_link is None:
                link_res = ExternalIdentityLink.create(
                    user_id=user.id,
                    idp_issuer=idp_issuer,
                    idp_subject=idp_subject,
                    idp_realm_name=idp_realm_name,
                    now_utc=now_utc,
                )
                if link_res.is_err:
                    return Result.fail(link_res.unwrap_err())
                save_link = await tx.external_identities.save_link(link_res.unwrap())
                if save_link.is_err:
                    return Result.fail(save_link.unwrap_err())

            existing_member = await tx.memberships.get_for_user_and_tenant(
                tenant_id=tenant.tenant_id, user_id=user.id
            )
            membership = TenantMembership(
                id=(
                    existing_member.id
                    if existing_member is not None
                    else generate_id(ControlPlaneIdPrefix.MEMBERSHIP.value)
                ),
                tenant_id=tenant.tenant_id,
                user_id=user.id,
                role_code=role_code,
                is_active=True,
                created_at_utc=(
                    existing_member.created_at_utc if existing_member is not None else now_utc
                ),
                updated_at_utc=now_utc,
            )
            save_member = await tx.memberships.save(membership)
            if save_member.is_err:
                return Result.fail(save_member.unwrap_err())

            result = InvitedUserResult(
                user_id=user.id,
                tenant_id=tenant.tenant_id,
                email=user.email,
                role_code=role_code,
                idp_realm_name=idp_realm_name,
                idp_subject=idp_subject,
            )
            idem_res = await tx.idempotency.save(
                IdempotencyRecord(
                    scope_key=tenant.tenant_id,
                    operation=self._OP_NAME,
                    idempotency_key=idempotency_key,
                    request_payload_sha256=request_sha256,
                    response_json=json.dumps(
                        {
                            "user_id": result.user_id,
                            "tenant_id": result.tenant_id,
                            "email": result.email,
                            "role_code": result.role_code,
                            "idp_realm_name": result.idp_realm_name,
                            "idp_subject": result.idp_subject,
                        },
                        separators=(",", ":"),
                    ),
                    created_at_utc=now_utc,
                )
            )
            if idem_res.is_err:
                return Result.fail(idem_res.unwrap_err())
            await tx.commit()
            return Result.ok(result)


__all__ = ["InviteTenantUserCommand", "InviteTenantUserUseCase", "InvitedUserResult"]
