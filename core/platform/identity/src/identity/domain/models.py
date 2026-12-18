"""Pure domain aggregates and entities for Control Plane identity directory."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from typing import ClassVar

from identity.domain.constants import IdentityIdPrefix, UserAccountStatus
from identity.domain.events import UserStatusChanged
from seedwork import (
    AggregateRoot,
    DomainError,
    Result,
    ValidationError,
    generate_id,
    normalize_optional_utc,
)

_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_DOMAIN_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9-]+)+$")


def validate_email(raw_email: str) -> Result[str, DomainError]:
    """Validate and normalize an email address."""
    cleaned = raw_email.strip().lower()
    if not cleaned or len(cleaned) > 320 or _EMAIL_RE.fullmatch(cleaned) is None:
        return Result.fail(
            ValidationError(
                code="INVALID_EMAIL",
                message="Email address is invalid.",
            )
        )
    return Result.ok(cleaned)


def normalize_issuer_url(raw_issuer: str) -> Result[str, DomainError]:
    """Normalize an OIDC issuer URL (stripping trailing slash)."""
    cleaned = raw_issuer.strip().rstrip("/")
    if not cleaned or (not cleaned.startswith("https://") and not cleaned.startswith("http://")):
        return Result.fail(
            ValidationError(
                code="INVALID_ISSUER_URL",
                message="OIDC issuer URL must begin with http:// or https://.",
            )
        )
    return Result.ok(cleaned)


@dataclass(kw_only=True, eq=False)
class UserIdentity(AggregateRoot):
    """Canonical Control Plane user identity directory record."""

    ID_PREFIX: ClassVar[str] = IdentityIdPrefix.USER.value

    id: str
    email: str
    display_name: str
    status: UserAccountStatus
    created_at_utc: datetime
    updated_at_utc: datetime

    @classmethod
    def create(
        cls,
        *,
        email: str,
        display_name: str,
        now_utc: datetime,
        user_id: str | None = None,
    ) -> Result[UserIdentity, DomainError]:
        email_res = validate_email(email)
        if email_res.is_err:
            return Result.fail(email_res.unwrap_err())
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap()
        if ts is None:
            return Result.fail(
                ValidationError(code="INVALID_TIMESTAMP", message="Timestamp cannot be None.")
            )
        clean_email = email_res.unwrap()
        clean_name = display_name.strip() or clean_email.split("@", maxsplit=1)[0]
        resolved_id = user_id.strip() if user_id and user_id.strip() else cls.new_id()
        return Result.ok(
            cls(
                id=resolved_id,
                email=clean_email,
                display_name=clean_name,
                status=UserAccountStatus.ACTIVE,
                created_at_utc=ts,
                updated_at_utc=ts,
            )
        )

    def set_status(
        self, new_status: UserAccountStatus, *, now_utc: datetime
    ) -> Result[None, DomainError]:
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap()
        if ts is None:
            return Result.fail(
                ValidationError(code="INVALID_TIMESTAMP", message="Timestamp cannot be None.")
            )
        if self.status is new_status:
            return Result.ok(None)
        prev = self.status
        self.status = new_status
        self.updated_at_utc = ts
        self.add_domain_event(
            UserStatusChanged(
                event_type="identity.user_status_changed",
                aggregate_id=self.id,
                user_id=self.id,
                previous_status=prev.value,
                new_status=new_status.value,
            )
        )
        return Result.ok(None)


@dataclass(frozen=True)
class ExternalIdentityLink:
    """Binding from an external ``(idp_issuer, idp_subject)`` pair to a canonical ``UserIdentity``."""

    id: str
    user_id: str
    idp_issuer: str
    idp_subject: str
    idp_realm_name: str
    created_at_utc: datetime

    @classmethod
    def create(
        cls,
        *,
        user_id: str,
        idp_issuer: str,
        idp_subject: str,
        idp_realm_name: str,
        now_utc: datetime,
    ) -> Result[ExternalIdentityLink, DomainError]:
        iss_res = normalize_issuer_url(idp_issuer)
        if iss_res.is_err:
            return Result.fail(iss_res.unwrap_err())
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err or ts_res.unwrap() is None:
            return Result.fail(
                ValidationError(code="INVALID_TIMESTAMP", message="Aware UTC timestamp required.")
            )
        clean_uid = user_id.strip()
        clean_sub = idp_subject.strip()
        clean_realm = idp_realm_name.strip()
        if not clean_uid or not clean_sub or not clean_realm:
            return Result.fail(
                ValidationError(
                    code="INVALID_EXTERNAL_IDENTITY",
                    message="user_id, idp_subject, and idp_realm_name must be non-empty.",
                )
            )
        ts = ts_res.unwrap()
        return Result.ok(
            cls(
                id=generate_id(IdentityIdPrefix.EXTERNAL_IDENTITY.value),
                user_id=clean_uid,
                idp_issuer=iss_res.unwrap(),
                idp_subject=clean_sub,
                idp_realm_name=clean_realm,
                created_at_utc=ts,
            )
        )


@dataclass(frozen=True)
class EmailDomainRoute:
    """DNS-verified enterprise email domain mapping for Home Realm Discovery & auto-link."""

    id: str
    domain: str
    tenant_id: str
    idp_issuer: str
    idp_realm_name: str
    sso_enforced: bool
    verified_at_utc: datetime | None
    created_at_utc: datetime

    @property
    def is_verified(self) -> bool:
        return self.verified_at_utc is not None

    @classmethod
    def create(
        cls,
        *,
        domain: str,
        tenant_id: str,
        idp_issuer: str,
        idp_realm_name: str,
        now_utc: datetime,
        sso_enforced: bool = False,
        verified_at_utc: datetime | None = None,
    ) -> Result[EmailDomainRoute, DomainError]:
        clean_domain = domain.strip().lower()
        if not clean_domain or _DOMAIN_RE.fullmatch(clean_domain) is None:
            return Result.fail(
                ValidationError(
                    code="INVALID_EMAIL_DOMAIN",
                    message=f"Invalid DNS email domain '{domain}'.",
                )
            )
        iss_res = normalize_issuer_url(idp_issuer)
        if iss_res.is_err:
            return Result.fail(iss_res.unwrap_err())
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        resolved_verified: datetime | None = None
        if verified_at_utc is not None:
            ver_res = normalize_optional_utc(verified_at_utc, field_name="verified_at_utc")
            if ver_res.is_err:
                return Result.fail(ver_res.unwrap_err())
            resolved_verified = ver_res.unwrap()
        ts = ts_res.unwrap()
        clean_tenant = tenant_id.strip()
        clean_realm = idp_realm_name.strip()
        if not clean_tenant or not clean_realm:
            return Result.fail(
                ValidationError(
                    code="INVALID_EMAIL_DOMAIN_ROUTE",
                    message="tenant_id and idp_realm_name must be non-empty.",
                )
            )
        return Result.ok(
            cls(
                id=generate_id(IdentityIdPrefix.EMAIL_DOMAIN_ROUTE.value),
                domain=clean_domain,
                tenant_id=clean_tenant,
                idp_issuer=iss_res.unwrap(),
                idp_realm_name=clean_realm,
                sso_enforced=sso_enforced,
                verified_at_utc=resolved_verified,
                created_at_utc=ts,
            )
        )


@dataclass(frozen=True)
class TrustedIssuerConfig:
    """Trusted OIDC Issuer descriptor aligned directly with ``authz.TrustedIssuerDTO``."""

    id: str
    issuer_url: str
    allowed_audiences: tuple[str, ...]
    jwks_uri: str | None = None
    allowed_azp: tuple[str, ...] = ()
    host_header_override: str | None = None
    is_active: bool = True
    created_at_utc: datetime | None = None
    updated_at_utc: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        issuer_url: str,
        allowed_audiences: tuple[str, ...],
        now_utc: datetime,
        jwks_uri: str | None = None,
        allowed_azp: tuple[str, ...] = (),
        host_header_override: str | None = None,
        is_active: bool = True,
    ) -> Result[TrustedIssuerConfig, DomainError]:
        iss_res = normalize_issuer_url(issuer_url)
        if iss_res.is_err:
            return Result.fail(iss_res.unwrap_err())
        clean_aud = tuple(a.strip() for a in allowed_audiences if a and a.strip())
        if not clean_aud:
            return Result.fail(
                ValidationError(
                    code="INVALID_TRUSTED_ISSUER",
                    message="allowed_audiences must contain at least one non-empty audience.",
                )
            )
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err or ts_res.unwrap() is None:
            return Result.fail(
                ValidationError(code="INVALID_TIMESTAMP", message="Aware UTC timestamp required.")
            )
        ts = ts_res.unwrap()
        if ts is None:
            return Result.fail(
                ValidationError(code="INVALID_TIMESTAMP", message="Aware UTC timestamp required.")
            )
        clean_azp = tuple(a.strip() for a in allowed_azp if a and a.strip())
        clean_jwks = jwks_uri.strip() if jwks_uri and jwks_uri.strip() else None
        clean_host: str | None = None
        if host_header_override is not None:
            if not host_header_override or any(
                ord(ch) <= 32 or ord(ch) == 127 for ch in host_header_override
            ):
                return Result.fail(
                    ValidationError(
                        code="INVALID_HOST_HEADER_OVERRIDE",
                        message=(
                            "host_header_override must not be empty or contain "
                            "whitespace/control characters."
                        ),
                    )
                )
            clean_host = host_header_override
        return Result.ok(
            cls(
                id=generate_id(IdentityIdPrefix.TRUSTED_ISSUER.value),
                issuer_url=iss_res.unwrap(),
                allowed_audiences=clean_aud,
                jwks_uri=clean_jwks,
                allowed_azp=clean_azp,
                host_header_override=clean_host,
                is_active=is_active,
                created_at_utc=ts,
                updated_at_utc=ts,
            )
        )


__all__ = [
    "EmailDomainRoute",
    "ExternalIdentityLink",
    "TrustedIssuerConfig",
    "UserIdentity",
    "normalize_issuer_url",
    "validate_email",
]
