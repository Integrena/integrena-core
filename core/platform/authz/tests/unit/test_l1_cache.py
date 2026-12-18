"""Unit tests for BoundedTtlLru and L1LruPrincipalCache."""

from __future__ import annotations

import pytest

from authz.adapters import BoundedTtlLru, L1LruPrincipalCache
from authz.domain import OrgUnitLevel, OrgUnitNodeDTO, PrincipalSnapshotDTO, RoleDefinitionDTO


@pytest.mark.unit
def test_bounded_ttl_lru_evicts_least_recently_used_entry() -> None:
    now = [100.0]
    cache = BoundedTtlLru[str](max_entries=2, ttl_seconds=60.0, clock=lambda: now[0])
    cache.set("a", "1")
    cache.set("b", "2")
    assert cache.get("a") == "1"  # promotes 'a'
    cache.set("c", "3")  # evicts 'b'
    assert cache.get("b") is None
    assert cache.get("a") == "1"
    assert cache.get("c") == "3"


@pytest.mark.unit
def test_bounded_ttl_lru_rejects_non_finite_ttl() -> None:
    with pytest.raises(ValueError, match="ttl_seconds"):
        BoundedTtlLru[str](max_entries=4, ttl_seconds=float("nan"))
    with pytest.raises(ValueError, match="ttl_seconds"):
        BoundedTtlLru[str](max_entries=4, ttl_seconds=float("inf"))


@pytest.mark.unit
def test_bounded_ttl_lru_expires_stale_entries() -> None:
    now = [100.0]
    cache = BoundedTtlLru[str](max_entries=4, ttl_seconds=10.0, clock=lambda: now[0])
    cache.set("k", "v")
    assert cache.get("k") == "v"
    cache.set("k", "v2", ttl_seconds=0.0)
    assert cache.get("k") is None
    cache.set("k2", "v2")
    now[0] = 110.0
    assert cache.get("k2") is None
    cache.clear()
    assert len(cache) == 0


@pytest.mark.unit
def test_l1_lru_principal_cache_supports_invalidation_per_token_jti_ttl() -> None:
    now = [0.0]
    cache = L1LruPrincipalCache(max_revoked_jtis=2, clock=lambda: now[0])
    snap = PrincipalSnapshotDTO(user_id="usr_1")
    node = OrgUnitNodeDTO("opco_1", "Acme", OrgUnitLevel.OPERATING_COMPANY, "opco_1")
    role = RoleDefinitionDTO("role_custom", "Custom", frozenset({"ops:viewer"}))

    cache.set_principal("usr_1", snap)
    cache.set_org_unit_chain("opco_1", (node,))
    cache.set_role("role_custom", role)
    cache.revoke_jti("jti_99", ttl_seconds=7200.0)

    assert cache.get_principal("usr_1") == snap
    assert cache.get_org_unit_chain("opco_1") == (node,)
    assert cache.get_role("role_custom") == role
    assert cache.is_jti_revoked("jti_99") is True
    assert cache.is_jti_revoked("jti_other") is False

    cache.invalidate_principal("usr_1")
    cache.invalidate_org_unit_chain("opco_1")
    cache.invalidate_role("role_custom")
    assert cache.get_principal("usr_1") is None
    assert cache.get_org_unit_chain("opco_1") is None
    assert cache.get_role("role_custom") is None

    # Overflowing live JTI revocations fails closed rather than resurrecting revoked tokens
    cache.revoke_jti("jti_100", ttl_seconds=7200.0)
    cache.revoke_jti("jti_101", ttl_seconds=7200.0)
    assert cache.revocation_overflow is True
    assert cache.is_jti_revoked("any_jti") is True
    cache.clear()
    assert cache.revocation_overflow is False


@pytest.mark.unit
def test_l1_lru_principal_cache_zero_ttl_revoke_does_not_trigger_overflow() -> None:
    now = [0.0]
    cache = L1LruPrincipalCache(max_revoked_jtis=2, clock=lambda: now[0])
    cache.revoke_jti("jti_1", ttl_seconds=60.0)
    cache.revoke_jti("jti_2", ttl_seconds=60.0)
    assert cache.revocation_overflow is False
    cache.revoke_jti("jti_3", ttl_seconds=0.0)
    assert cache.revocation_overflow is False
    assert cache.is_jti_revoked("jti_3") is False
    cache.revoke_jti("jti_1", ttl_seconds=0.0)
    assert cache.is_jti_revoked("jti_1") is False
