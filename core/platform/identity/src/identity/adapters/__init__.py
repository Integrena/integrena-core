"""Outbound infrastructure adapters for Control Plane identity package."""

from identity.adapters.casdoor_admin import CasdoorAdminAdapter, CasdoorAdminOptions
from identity.adapters.models import (
    ControlEmailDomainRouteRecord,
    ControlExternalIdentityRecord,
    ControlIdentityOutboxRecord,
    ControlTrustedIssuerRecord,
    ControlUserRecord,
    IdentityControlBase,
)
from identity.adapters.sqlalchemy_email_domain_route_repo import (
    SqlAlchemyEmailDomainRouteRepository,
)
from identity.adapters.sqlalchemy_external_identity_repo import (
    SqlAlchemyExternalIdentityRepository,
)
from identity.adapters.sqlalchemy_identity_uow import (
    SessionExternalIdentityRepository,
    SessionUserDirectoryRepository,
    SqlAlchemyIdentityUnitOfWork,
)
from identity.adapters.sqlalchemy_trusted_issuer_directory import SqlAlchemyTrustedIssuerDirectory
from identity.adapters.sqlalchemy_user_directory_repo import SqlAlchemyUserDirectoryRepository

__all__ = [
    "CasdoorAdminAdapter",
    "CasdoorAdminOptions",
    "ControlEmailDomainRouteRecord",
    "ControlExternalIdentityRecord",
    "ControlIdentityOutboxRecord",
    "ControlTrustedIssuerRecord",
    "ControlUserRecord",
    "IdentityControlBase",
    "SessionExternalIdentityRepository",
    "SessionUserDirectoryRepository",
    "SqlAlchemyEmailDomainRouteRepository",
    "SqlAlchemyExternalIdentityRepository",
    "SqlAlchemyIdentityUnitOfWork",
    "SqlAlchemyTrustedIssuerDirectory",
    "SqlAlchemyUserDirectoryRepository",
]
