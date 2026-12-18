"""Outbound SQLAlchemy & ACL adapters for Multi-Tenant SaaS Control Plane."""

from control_plane.adapters.authz_projection import to_authz_trusted_issuer
from control_plane.adapters.models import (
    ControlAppRecord,
    ControlAppSubscriptionRecord,
    ControlCellPromotionRecord,
    ControlIdempotencyKeyRecord,
    ControlPlaneSaasBase,
    ControlSaasTenantRecord,
    ControlTenantMembershipRecord,
)
from control_plane.adapters.sharding_placement import SqlAlchemyShardPlacementAdapter
from control_plane.adapters.sqlalchemy_app_catalog_repo import SqlAlchemyAppCatalogRepository
from control_plane.adapters.sqlalchemy_app_subscription_repo import (
    SqlAlchemyAppSubscriptionRepository,
)
from control_plane.adapters.sqlalchemy_cell_promotion_repo import SqlAlchemyCellPromotionRepository
from control_plane.adapters.sqlalchemy_control_plane_uow import SqlAlchemyControlPlaneUnitOfWork
from control_plane.adapters.sqlalchemy_idempotency_repo import SqlAlchemyIdempotencyRepository
from control_plane.adapters.sqlalchemy_membership_repo import SqlAlchemyMembershipRepository
from control_plane.adapters.sqlalchemy_saas_tenant_repo import SqlAlchemySaaSTenantRepository

__all__ = [
    "ControlAppRecord",
    "ControlAppSubscriptionRecord",
    "ControlCellPromotionRecord",
    "ControlIdempotencyKeyRecord",
    "ControlPlaneSaasBase",
    "ControlSaasTenantRecord",
    "ControlTenantMembershipRecord",
    "SqlAlchemyAppCatalogRepository",
    "SqlAlchemyAppSubscriptionRepository",
    "SqlAlchemyCellPromotionRepository",
    "SqlAlchemyControlPlaneUnitOfWork",
    "SqlAlchemyIdempotencyRepository",
    "SqlAlchemyMembershipRepository",
    "SqlAlchemySaaSTenantRepository",
    "SqlAlchemyShardPlacementAdapter",
    "to_authz_trusted_issuer",
]
