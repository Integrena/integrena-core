"""Unit tests for BoundedTtlLru and L1LruPrincipalCache."""

from __future__ import annotations

import pytest

from authz.adapters import BoundedTtlLru, L1LruPrincipalCache
from authz.domain import OrgUnitLevel, OrgUnitNodeDTO, PrincipalSnapshotDTO, RoleDefinitionDTO


@pytest.mark.unit
def test_bounded_ttl_lru_evicts_least_recently_used_entry() -> None:
    now = [100.0]
    cache = BoundedTtlLru[str, str](max_entries=2, ttl_seconds=60.0, clock=lambda: now[0])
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
        BoundedTtlLru[str, str](max_entries=4, ttl_seconds=float("nan"))
    with pytest.raises(ValueError, match="ttl_seconds"):
        BoundedTtlLru[str, str](max_entries=4, ttl_seconds=float("inf"))


@pytest.mark.unit
def test_bounded_ttl_lru_expires_stale_entries() -> None:
    now = [100.0]
    cache = BoundedTtlLru[str, str](max_entries=4, ttl_seconds=10.0, clock=lambda: now[0])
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


@pytest.mark.unit
def test_l1_lru_principal_cache_isolates_entries_across_scopes() -> None:
    now = [0.0]
    cache = L1LruPrincipalCache(clock=lambda: now[0])
    snap_a = PrincipalSnapshotDTO(user_id="usr_shared", email="a@alpha.test")
    snap_b = PrincipalSnapshotDTO(user_id="usr_shared", email="b@beta.test")
    org_a = (OrgUnitNodeDTO("opco_root", "Alpha", OrgUnitLevel.OPERATING_COMPANY, "opco_root"),)
    org_b = (OrgUnitNodeDTO("opco_root", "Beta", OrgUnitLevel.OPERATING_COMPANY, "opco_root"),)
    role_a = RoleDefinitionDTO("ops_admin", "Alpha Admin", frozenset({"ops:viewer"}))
    role_b = RoleDefinitionDTO("ops_admin", "Beta Admin", frozenset({"ops:operator"}))

    cache.set_principal("usr_shared", snap_a, isolation_scope="scope_a")
    cache.set_principal("usr_shared", snap_b, isolation_scope="scope_b")
    cache.set_org_unit_chain("opco_root", org_a, isolation_scope="scope_a")
    cache.set_org_unit_chain("opco_root", org_b, isolation_scope="scope_b")
    cache.set_role("ops_admin", role_a, isolation_scope="scope_a")
    cache.set_role("ops_admin", role_b, isolation_scope="scope_b")

    assert cache.get_principal("usr_shared", isolation_scope="scope_a") == snap_a
    assert cache.get_principal("usr_shared", isolation_scope="scope_b") == snap_b
    assert cache.get_org_unit_chain("opco_root", isolation_scope="scope_a") == org_a
    assert cache.get_org_unit_chain("opco_root", isolation_scope="scope_b") == org_b
    assert cache.get_role("ops_admin", isolation_scope="scope_a") == role_a
    assert cache.get_role("ops_admin", isolation_scope="scope_b") == role_b
    assert cache.get_principal("usr_shared") is None


@pytest.mark.unit
def test_l1_lru_jti_overflow_in_one_scope_does_not_block_sibling_scope() -> None:
    now = [0.0]
    cache = L1LruPrincipalCache(max_revoked_jtis=1, clock=lambda: now[0])
    cache.revoke_jti("jti_a1", ttl_seconds=600.0, isolation_scope="scope_a")
    cache.revoke_jti("jti_a2", ttl_seconds=600.0, isolation_scope="scope_a")

    assert cache.is_revocation_overflowed(isolation_scope="scope_a") is True
    assert cache.is_jti_revoked("unseen_jti", isolation_scope="scope_a") is True
    assert cache.is_revocation_overflowed(isolation_scope="scope_b") is False
    assert cache.is_jti_revoked("unseen_jti", isolation_scope="scope_b") is False


@pytest.mark.unit
def test_l1_lru_fails_closed_globally_when_max_revocation_scopes_exceeded() -> None:
    now = [0.0]
    cache = L1LruPrincipalCache(max_revocation_scopes=1, clock=lambda: now[0])
    cache.revoke_jti("jti_a", ttl_seconds=60.0, isolation_scope="scope_a")
    cache.revoke_jti("jti_b", ttl_seconds=60.0, isolation_scope="scope_b")

    assert cache.is_revocation_overflowed(isolation_scope="scope_c") is True
    assert cache.is_jti_revoked("unseen_jti", isolation_scope="scope_c") is True


@pytest.mark.unit
def test_l1_lru_reclaims_expired_revocation_scope_before_global_overflow() -> None:
    now = [0.0]
    cache = L1LruPrincipalCache(max_revocation_scopes=1, clock=lambda: now[0])
    cache.revoke_jti("jti_a", ttl_seconds=10.0, isolation_scope="scope_a")
    now[0] = 20.0
    cache.revoke_jti("jti_b", ttl_seconds=60.0, isolation_scope="scope_b")

    assert cache.is_revocation_overflowed(isolation_scope="scope_b") is False
    assert cache.is_jti_revoked("jti_b", isolation_scope="scope_b") is True
    assert cache.is_jti_revoked("other", isolation_scope="scope_b") is False


@pytest.mark.unit
def test_l1_lru_rejects_blank_isolation_scope() -> None:
    cache = L1LruPrincipalCache()
    with pytest.raises(ValueError, match="isolation_scope"):
        cache.get_principal("usr_1", isolation_scope="   ")


@pytest.mark.unit
def test_l1_lru_enforces_global_total_revoked_jti_cap_across_scopes() -> None:
    now = [0.0]
    cache = L1LruPrincipalCache(
        max_revoked_jtis=10,
        max_total_revoked_jtis=2,
        clock=lambda: now[0],
    )
    cache.revoke_jti("jti_a1", ttl_seconds=60.0, isolation_scope="scope_a")
    cache.revoke_jti("jti_b1", ttl_seconds=60.0, isolation_scope="scope_b")
    cache.revoke_jti("jti_c1", ttl_seconds=60.0, isolation_scope="scope_c")

    assert cache.is_revocation_overflowed(isolation_scope="scope_c") is True
    assert cache.is_jti_revoked("any_jti", isolation_scope="scope_a") is True


@pytest.mark.unit
def test_l1_lru_self_heals_scope_overflow_latch_after_ttl_expires() -> None:
    now = [0.0]
    cache = L1LruPrincipalCache(max_revoked_jtis=1, clock=lambda: now[0])
    cache.revoke_jti("jti_a1", ttl_seconds=30.0, isolation_scope="scope_a")
    cache.revoke_jti("jti_a2", ttl_seconds=30.0, isolation_scope="scope_a")
    assert cache.is_revocation_overflowed(isolation_scope="scope_a") is True

    now[0] = 31.0
    assert cache.is_revocation_overflowed(isolation_scope="scope_a") is False
    assert cache.is_jti_revoked("fresh_jti", isolation_scope="scope_a") is False


@pytest.mark.unit
def test_l1_lru_clear_scope_evicts_only_targeted_scope() -> None:
    cache = L1LruPrincipalCache()
    snap_a = PrincipalSnapshotDTO(user_id="usr_1")
    snap_b = PrincipalSnapshotDTO(user_id="usr_1")
    cache.set_principal("usr_1", snap_a, isolation_scope="scope_a")
    cache.set_principal("usr_1", snap_b, isolation_scope="scope_b")
    cache.revoke_jti("jti_1", ttl_seconds=60.0, isolation_scope="scope_a")
    cache.revoke_jti("jti_1", ttl_seconds=60.0, isolation_scope="scope_b")

    cache.clear_scope("scope_a")
    assert cache.get_principal("usr_1", isolation_scope="scope_a") is None
    assert cache.is_jti_revoked("jti_1", isolation_scope="scope_a") is False
    assert cache.get_principal("usr_1", isolation_scope="scope_b") == snap_b
    assert cache.is_jti_revoked("jti_1", isolation_scope="scope_b") is True


@pytest.mark.unit
def test_l1_lru_global_cap_reclaim_preserves_newly_created_scope_bucket() -> None:
    now = [0.0]
    cache = L1LruPrincipalCache(
        max_revoked_jtis=2,
        max_total_revoked_jtis=2,
        clock=lambda: now[0],
    )
    cache.revoke_jti("j1", ttl_seconds=10.0, isolation_scope="scope_old")
    cache.revoke_jti("j2", ttl_seconds=10.0, isolation_scope="scope_old")
    now[0] = 20.0

    cache.revoke_jti("j3", ttl_seconds=60.0, isolation_scope="scope_new")
    assert cache.is_revocation_overflowed(isolation_scope="scope_new") is False
    assert cache.is_jti_revoked("j3", isolation_scope="scope_new") is True
    assert cache.is_jti_revoked("other", isolation_scope="scope_new") is False
