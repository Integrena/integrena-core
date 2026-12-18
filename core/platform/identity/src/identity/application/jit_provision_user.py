"""OIDC JIT User Provisioning Use Case with atomic UoW + Anti-Pre-Hijacking guards."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

import structlog

from identity.domain import (
    ExternalIdentityLink,
    UserIdentity,
    UserProvisionedJit,
    normalize_issuer_url,
    validate_email,
)
from identity.ports import (
    EmailDomainRouteRepositoryPort,
    ExternalIdentityRepositoryPort,
    IdentityUnitOfWorkPort,
    TrustedIssuerDirectoryPort,
    UserDirectoryRepositoryPort,
)
from seedwork import (
    AuthorizationError,
    ConflictError,
    DomainError,
    Result,
    ValidationError,
    normalize_optional_utc,
)

logger = structlog.get_logger(__name__)


def _utc_clock() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class JitProvisionUserCommand:
    """Co-located CQRS command from verified OIDC TokenClaims."""

    idp_issuer: str
    idp_subject: str
    idp_realm_name: str
    email: str
    email_verified: bool
    display_name: str


@dataclass(frozen=True)
class JitProvisionUserResult:
    """Resolved canonical Control Plane user + external identity binding."""

    user_id: str
    external_identity: ExternalIdentityLink
    created: bool


class JitProvisionUserUseCase:
    """Just-In-Time user provisioning enforcing trusted issuers and anti-pre-hijacking guards."""

    def __init__(
        self,
        *,
        uow: IdentityUnitOfWorkPort,
        domain_routes: EmailDomainRouteRepositoryPort,
        trusted_issuers: TrustedIssuerDirectoryPort,
        clock: Callable[[], datetime] = _utc_clock,
    ) -> None:
        self._uow = uow
        self._domain_routes = domain_routes
        self._trusted_issuers = trusted_issuers
        self._clock = clock

    async def execute(
        self, command: JitProvisionUserCommand
    ) -> Result[JitProvisionUserResult, DomainError]:
        iss_res = normalize_issuer_url(command.idp_issuer)
        if iss_res.is_err:
            return Result.fail(iss_res.unwrap_err())
        normalized_issuer = iss_res.unwrap()

        clean_subject = command.idp_subject.strip()
        clean_realm = command.idp_realm_name.strip()
        if not clean_subject or not clean_realm:
            return Result.fail(
                ValidationError(
                    code="INVALID_OIDC_SUBJECT",
                    message="idp_subject and idp_realm_name are required.",
                )
            )

        trusted = await self._trusted_issuers.find_active_by_issuer_url(normalized_issuer)
        if trusted is None or not trusted.is_active:
            logger.error("jit_provision_untrusted_issuer", idp_issuer=normalized_issuer)
            return Result.fail(
                AuthorizationError(
                    code="UNTRUSTED_ISSUER",
                    message=f"OIDC issuer '{normalized_issuer}' is not registered or active.",
                )
            )

        email_res = validate_email(command.email)
        if email_res.is_err:
            return Result.fail(email_res.unwrap_err())
        clean_email = email_res.unwrap()

        now_res = normalize_optional_utc(self._clock(), field_name="clock")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        now_utc = now_res.unwrap()

        async with self._uow.begin() as tx:
            res = await self._provision_in_tx(
                users=tx.users,
                ext_repo=tx.external_identities,
                normalized_issuer=normalized_issuer,
                clean_subject=clean_subject,
                clean_realm=clean_realm,
                clean_email=clean_email,
                email_verified=command.email_verified,
                display_name=command.display_name,
                now_utc=now_utc,
            )
            if res.is_err:
                return res
            await tx.commit()
            return res

    async def _provision_in_tx(
        self,
        *,
        users: UserDirectoryRepositoryPort,
        ext_repo: ExternalIdentityRepositoryPort,
        normalized_issuer: str,
        clean_subject: str,
        clean_realm: str,
        clean_email: str,
        email_verified: bool,
        display_name: str,
        now_utc: datetime,
    ) -> Result[JitProvisionUserResult, DomainError]:
        existing_link = await ext_repo.find_by_issuer_and_subject(
            idp_issuer=normalized_issuer, idp_subject=clean_subject
        )
        if existing_link is not None:
            return Result.ok(
                JitProvisionUserResult(
                    user_id=existing_link.user_id,
                    external_identity=existing_link,
                    created=False,
                )
            )

        existing_user = await users.find_by_email(clean_email)
        if existing_user is not None:
            if not await self._is_authorized_enterprise_auto_link(
                email=clean_email,
                email_verified=email_verified,
                idp_issuer=normalized_issuer,
                idp_realm_name=clean_realm,
            ):
                logger.error(
                    "jit_provision_pre_hijack_blocked",
                    idp_issuer=normalized_issuer,
                    idp_subject=clean_subject,
                    email_verified=email_verified,
                )
                return Result.fail(
                    ConflictError(
                        code="EMAIL_LINK_REQUIRES_VERIFIED_SSO",
                        message=(
                            "An account with this email already exists. Verified enterprise SSO "
                            "domain ownership is required for automatic account linking."
                        ),
                    )
                )
            target_user = existing_user
            created = False
        else:
            user_res = UserIdentity.create(
                email=clean_email, display_name=display_name, now_utc=now_utc
            )
            if user_res.is_err:
                return Result.fail(user_res.unwrap_err())
            new_user = user_res.unwrap()
            new_user.add_domain_event(
                UserProvisionedJit(
                    event_type="identity.user_provisioned_jit",
                    aggregate_id=new_user.id,
                    user_id=new_user.id,
                    email=new_user.email,
                    idp_issuer=normalized_issuer,
                    idp_subject=clean_subject,
                )
            )
            saved_user = await users.save(new_user)
            if saved_user.is_err:
                return Result.fail(saved_user.unwrap_err())
            target_user = saved_user.unwrap()
            created = True

        link_res = ExternalIdentityLink.create(
            user_id=target_user.id,
            idp_issuer=normalized_issuer,
            idp_subject=clean_subject,
            idp_realm_name=clean_realm,
            now_utc=now_utc,
        )
        if link_res.is_err:
            return Result.fail(link_res.unwrap_err())
        save_link = await ext_repo.save_link(link_res.unwrap())
        if save_link.is_err:
            return Result.fail(save_link.unwrap_err())
        saved_link = save_link.unwrap()
        logger.info(
            "jit_provision_user_resolved",
            user_id=target_user.id,
            idp_issuer=normalized_issuer,
            idp_realm=clean_realm,
            created=created,
        )
        return Result.ok(
            JitProvisionUserResult(
                user_id=target_user.id, external_identity=saved_link, created=created
            )
        )

    async def _is_authorized_enterprise_auto_link(
        self,
        *,
        email: str,
        email_verified: bool,
        idp_issuer: str,
        idp_realm_name: str,
    ) -> bool:
        if not email_verified:
            return False
        domain = email.rsplit("@", maxsplit=1)[1].lower()
        route = await self._domain_routes.find_by_domain(domain)
        if route is None or not route.is_verified:
            return False
        issuer_ok = route.idp_issuer.rstrip("/") == idp_issuer.rstrip("/")
        realm_ok = route.idp_realm_name == idp_realm_name
        return issuer_ok and realm_ok


__all__ = [
    "JitProvisionUserCommand",
    "JitProvisionUserResult",
    "JitProvisionUserUseCase",
]
