"""Explicit dot-notation ORM <-> Domain mappers and ACID identity outbox serializer."""

from __future__ import annotations

import json

from identity.adapters.models import (
    ControlEmailDomainRouteRecord,
    ControlExternalIdentityRecord,
    ControlIdentityOutboxRecord,
    ControlTrustedIssuerRecord,
    ControlUserRecord,
)
from identity.domain import (
    EmailDomainRoute,
    ExternalIdentityLink,
    TrustedIssuerConfig,
    UserAccountStatus,
    UserIdentity,
    UserProvisionedJit,
    UserStatusChanged,
)
from seedwork import DomainEvent


def user_to_domain(row: ControlUserRecord) -> UserIdentity:
    return UserIdentity(
        id=row.id,
        email=row.email,
        display_name=row.display_name,
        status=UserAccountStatus(row.status),
        created_at_utc=row.created_at_utc,
        updated_at_utc=row.updated_at_utc,
    )


def link_to_domain(row: ControlExternalIdentityRecord) -> ExternalIdentityLink:
    return ExternalIdentityLink(
        id=row.id,
        user_id=row.user_id,
        idp_issuer=row.idp_issuer,
        idp_subject=row.idp_subject,
        idp_realm_name=row.idp_realm_name,
        created_at_utc=row.created_at_utc,
    )


def route_to_domain(row: ControlEmailDomainRouteRecord) -> EmailDomainRoute:
    return EmailDomainRoute(
        id=row.id,
        domain=row.domain,
        tenant_id=row.tenant_id,
        idp_issuer=row.idp_issuer,
        idp_realm_name=row.idp_realm_name,
        sso_enforced=row.sso_enforced,
        verified_at_utc=row.verified_at_utc,
        created_at_utc=row.created_at_utc,
    )


def issuer_to_domain(row: ControlTrustedIssuerRecord) -> TrustedIssuerConfig:
    return TrustedIssuerConfig(
        id=row.id,
        issuer_url=row.issuer_url,
        allowed_audiences=tuple(row.allowed_audiences),
        jwks_uri=row.jwks_uri,
        allowed_azp=tuple(row.allowed_azp),
        host_header_override=row.host_header_override,
        is_active=row.is_active,
        created_at_utc=row.created_at_utc,
        updated_at_utc=row.updated_at_utc,
    )


def build_identity_outbox_record(event: DomainEvent) -> ControlIdentityOutboxRecord:
    """Explicitly serialize typed identity DomainEvents without dynamic reflection."""
    payload: dict[str, str]
    if isinstance(event, UserProvisionedJit):
        payload = {
            "user_id": event.user_id,
            "email": event.email,
            "idp_issuer": event.idp_issuer,
            "idp_subject": event.idp_subject,
        }
    elif isinstance(event, UserStatusChanged):
        payload = {
            "user_id": event.user_id,
            "previous_status": event.previous_status,
            "new_status": event.new_status,
        }
    else:
        payload = {"aggregate_id": event.aggregate_id}
    return ControlIdentityOutboxRecord(
        id=event.event_id,
        event_type=event.event_type,
        aggregate_id=event.aggregate_id,
        payload_json=json.dumps(payload, sort_keys=True, separators=(",", ":")),
        occurred_at_utc=event.occurred_at_utc,
        created_at_utc=event.occurred_at_utc,
    )


__all__ = [
    "build_identity_outbox_record",
    "issuer_to_domain",
    "link_to_domain",
    "route_to_domain",
    "user_to_domain",
]
