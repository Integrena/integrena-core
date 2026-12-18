"""Pure immutable domain events emitted by identity aggregates."""

from __future__ import annotations

from dataclasses import dataclass

from seedwork import DomainEvent


@dataclass(frozen=True, kw_only=True)
class UserProvisionedJit(DomainEvent):
    """Recorded when a user identity is provisioned via verified OIDC JIT login."""

    user_id: str
    email: str
    idp_issuer: str
    idp_subject: str


@dataclass(frozen=True, kw_only=True)
class UserStatusChanged(DomainEvent):
    """Recorded when a Control Plane user account transitions active <-> suspended."""

    user_id: str
    previous_status: str
    new_status: str


__all__ = [
    "UserProvisionedJit",
    "UserStatusChanged",
]
