"""Typed in-memory fake for ``IdentityProviderAdminPort`` with configurable failures."""

from __future__ import annotations

from dataclasses import dataclass, field

from identity.domain import (
    DEFAULT_GLOBAL_ORGANIZATION,
    EnterpriseSsoConfig,
    ExternalIdentityRef,
    RealmRef,
)
from identity.ports import IdentityProviderAdminPort
from seedwork import DomainError, NotFoundError, Result, UpstreamFailureError


@dataclass
class FakeIdentityProviderUser:
    """In-memory external user state for deterministic saga tests."""

    realm: str
    email: str
    display_name: str
    subject: str
    active: bool = True


@dataclass
class FakeIdentityProviderAdmin(IdentityProviderAdminPort):
    """Typed in-memory fake for ``IdentityProviderAdminPort`` with configurable failures."""

    public_issuer: str = "https://idp.integrena.test"
    users: dict[tuple[str, str], FakeIdentityProviderUser] = field(default_factory=dict)
    realms: dict[str, RealmRef] = field(default_factory=dict)
    fail_next_realm: bool = False
    fail_next_create_user: bool = False
    fail_next_delete_user: bool = False
    deleted_subjects: list[tuple[str, str]] = field(default_factory=list)
    active_mutations: list[tuple[str, str, bool]] = field(default_factory=list)

    async def create_user(
        self,
        *,
        realm: str,
        email: str,
        display_name: str,
        initial_password: str | None = None,
    ) -> Result[ExternalIdentityRef, DomainError]:
        del initial_password
        if self.fail_next_create_user:
            self.fail_next_create_user = False
            return Result.fail(
                UpstreamFailureError(code="FAKE_IDP_USER_ERR", message="IdP create_user failed.")
            )
        owner = realm.strip() or DEFAULT_GLOBAL_ORGANIZATION
        clean_email = email.strip().lower()
        for existing in self.users.values():
            if existing.realm == owner and existing.email == clean_email:
                return Result.ok(
                    ExternalIdentityRef(
                        idp_issuer=self.public_issuer,
                        idp_subject=existing.subject,
                        idp_realm_name=owner,
                        created=False,
                    )
                )
        subject = f"{owner}/u_{len(self.users) + 1}"
        self.users[(owner, subject)] = FakeIdentityProviderUser(
            realm=owner,
            email=clean_email,
            display_name=display_name,
            subject=subject,
            active=True,
        )
        return Result.ok(
            ExternalIdentityRef(
                idp_issuer=self.public_issuer,
                idp_subject=subject,
                idp_realm_name=owner,
                created=True,
            )
        )

    async def update_user(
        self,
        *,
        realm: str,
        external_subject: str,
        email: str | None = None,
        display_name: str | None = None,
    ) -> Result[None, DomainError]:
        owner = realm.strip() or DEFAULT_GLOBAL_ORGANIZATION
        user = self.users.get((owner, external_subject))
        if user is None:
            return Result.fail(NotFoundError(code="IDP_USER_NOT_FOUND", message="User missing."))
        if email is not None:
            user.email = email.strip().lower()
        if display_name is not None:
            user.display_name = display_name.strip()
        return Result.ok(None)

    async def set_user_active(
        self,
        *,
        realm: str,
        external_subject: str,
        active: bool,
    ) -> Result[None, DomainError]:
        owner = realm.strip() or DEFAULT_GLOBAL_ORGANIZATION
        user = self.users.get((owner, external_subject))
        if user is None:
            return Result.fail(NotFoundError(code="IDP_USER_NOT_FOUND", message="User missing."))
        user.active = active
        self.active_mutations.append((owner, external_subject, active))
        return Result.ok(None)

    async def delete_user(
        self,
        *,
        realm: str,
        external_subject: str,
    ) -> Result[None, DomainError]:
        if self.fail_next_delete_user:
            self.fail_next_delete_user = False
            return Result.fail(
                UpstreamFailureError(code="FAKE_IDP_DEL_ERR", message="IdP delete_user failed.")
            )
        owner = realm.strip() or DEFAULT_GLOBAL_ORGANIZATION
        user = self.users.pop((owner, external_subject), None)
        if user is None:
            return Result.fail(NotFoundError(code="IDP_USER_NOT_FOUND", message="User missing."))
        self.deleted_subjects.append((owner, external_subject))
        return Result.ok(None)

    async def provision_dedicated_enterprise_realm(
        self,
        *,
        slug: str,
        display_name: str,
        sso_config: EnterpriseSsoConfig | None = None,
    ) -> Result[RealmRef, DomainError]:
        del sso_config
        if self.fail_next_realm:
            self.fail_next_realm = False
            return Result.fail(
                UpstreamFailureError(
                    code="FAKE_IDP_REALM_ERR", message="IdP realm creation failed."
                )
            )
        realm_name = f"org_{slug.strip().lower()}"
        ref = RealmRef(
            idp_issuer=self.public_issuer,
            realm_name=realm_name,
            display_name=display_name,
        )
        self.realms[realm_name] = ref
        return Result.ok(ref)


__all__ = ["FakeIdentityProviderAdmin", "FakeIdentityProviderUser"]
