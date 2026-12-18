"""Mypy-checked in-memory fakes for Multi-Tenant SaaS Control Plane ports."""

from control_plane.testing.fakes import (
    FailNextMembershipRepository,
    InMemoryAppCatalogRepository,
    InMemoryAppSubscriptionRepository,
    InMemoryCellPromotionRepository,
    InMemoryIdempotencyRepository,
    InMemoryMembershipRepository,
    InMemorySaaSTenantRepository,
    InMemoryShardPlacementAdapter,
)
from control_plane.testing.uow_fake import InMemoryControlPlaneUnitOfWork

__all__ = [
    "FailNextMembershipRepository",
    "InMemoryAppCatalogRepository",
    "InMemoryAppSubscriptionRepository",
    "InMemoryCellPromotionRepository",
    "InMemoryControlPlaneUnitOfWork",
    "InMemoryIdempotencyRepository",
    "InMemoryMembershipRepository",
    "InMemorySaaSTenantRepository",
    "InMemoryShardPlacementAdapter",
]
