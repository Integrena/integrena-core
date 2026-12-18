"""Unit tests for GemCrosswalkActivities parent link resolution."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from temporalio.exceptions import ApplicationError

from energy.entities.models import GemEntityType
from energy.workflows.activities import GemCrosswalkActivities
from energy.workflows.contracts import ParentLinkCheckRequestDto
from entity_map import (
    EntityMapIdPrefix,
    GlobalEntityMapEntry,
)
from seedwork import generate_id

from ._fakes import InMemoryGemRepo


@pytest.mark.unit
async def test_gem_activity_resolves_linked_parent_external_id() -> None:
    t0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    entry = GlobalEntityMapEntry(
        id=generate_id(EntityMapIdPrefix.GLOBAL_ENTITY_MAP),
        entity_type=GemEntityType.SERVICE_POINT,
        canonical_id="SP-1",
        external_system="sap_isu",
        external_id="SAP-SP-999",
        created_at_utc=t0,
        updated_at_utc=t0,
    )
    acts = GemCrosswalkActivities(gem_repo=InMemoryGemRepo([entry]))

    linked = await acts.check_parent_gem_link(
        ParentLinkCheckRequestDto("SERVICE_POINT", "SP-1", "sap_isu")
    )
    assert linked.is_linked
    assert linked.external_parent_id == "SAP-SP-999"

    missing = await acts.check_parent_gem_link(
        ParentLinkCheckRequestDto("SERVICE_POINT", "SP-NONE", "sap_isu")
    )
    assert not missing.is_linked
    assert missing.external_parent_id is None


@pytest.mark.unit
async def test_gem_activity_rejects_invalid_entity_type() -> None:
    acts = GemCrosswalkActivities(gem_repo=InMemoryGemRepo())
    with pytest.raises(ApplicationError) as exc:
        await acts.check_parent_gem_link(ParentLinkCheckRequestDto("BOGUS", "SP-1", "sap_isu"))
    assert exc.value.non_retryable
    assert exc.value.type == "INVALID_ENTITY_TYPE"
