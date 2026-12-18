"""Dependency-injected Temporal activity checking Global Entity Map (GEM) parent links."""

from __future__ import annotations

from temporalio import activity

from energy.entities.models import GemEntityType
from energy.workflows.contracts import (
    ParentLinkCheckRequestDto,
    ParentLinkCheckResultDto,
)
from entity_map import GlobalEntityMapRepositoryPort
from temporal import ActivityQueueTarget, activity_tier, raise_temporal_non_retryable_error


class GemCrosswalkActivities:
    """Single-responsibility activity adapter for GEM parent-link lookups."""

    def __init__(self, *, gem_repo: GlobalEntityMapRepositoryPort) -> None:
        self._gem_repo = gem_repo

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name="energy.check_parent_gem_link")
    async def check_parent_gem_link(
        self, req: ParentLinkCheckRequestDto
    ) -> ParentLinkCheckResultDto:
        """Check whether a required parent entity already exists in GEM for the target system."""
        try:
            parent_type = GemEntityType(req.parent_entity_type.strip().upper())
        except ValueError:
            raise_temporal_non_retryable_error(
                code="INVALID_ENTITY_TYPE",
                message=f"Unsupported parent_entity_type '{req.parent_entity_type}'.",
            )
        entry = await self._gem_repo.resolve_external_id(
            entity_type=parent_type,
            canonical_id=req.parent_canonical_id,
            external_system=req.target_system,
        )
        if entry is None:
            return ParentLinkCheckResultDto(is_linked=False, external_parent_id=None)
        return ParentLinkCheckResultDto(is_linked=True, external_parent_id=entry.external_id)
