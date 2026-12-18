"""Unit tests for tenant slug normalization and deterministic collision variants."""

from __future__ import annotations

import pytest

from control_plane.domain import candidate_slugs, normalize_slug


@pytest.mark.unit
def test_slug_normalization_generates_deterministic_collision_variants() -> None:
    assert normalize_slug("  Acme Energy & Grid, Inc.!! ") == "acme-energy-grid-inc"
    assert normalize_slug("?") == "tenant"
    variants = candidate_slugs("Acme Co", max_variants=3)
    assert variants[:3] == ("acme-co", "acme-co-2", "acme-co-3")
    assert len(variants) == 4
