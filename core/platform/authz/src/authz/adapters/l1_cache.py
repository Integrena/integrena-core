"""Bounded L1 LRU + TTL in-process cache for Local PDP principals, orgs, roles & revoked JTIs."""

from __future__ import annotations

import math
import time
from collections import OrderedDict
from collections.abc import Callable

import structlog

from authz.domain import OrgUnitNodeDTO, PrincipalSnapshotDTO, RoleDefinitionDTO

logger = structlog.get_logger(__name__)

DEFAULT_ISOLATION_SCOPE = "default"
_MAX_SCOPE_RECLAIM_PER_OP = 8


class BoundedTtlLru[TKey, TValue]:
    """O(1) bounded LRU cache with finite monotonic TTL expiration (zero unbounded RAM growth)."""

    def __init__(
        self,
        *,
        max_entries: int,
        ttl_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if isinstance(max_entries, bool) or max_entries <= 0:
            raise ValueError("max_entries must be a positive integer")
        if not math.isfinite(ttl_seconds) or ttl_seconds <= 0.0:
            raise ValueError("ttl_seconds must be finite and positive")
        self._max_entries = max_entries
        self._ttl_seconds = ttl_seconds
        self._clock = clock
        self._items: OrderedDict[TKey, tuple[TValue, float]] = OrderedDict()

    @property
    def max_entries(self) -> int:
        return self._max_entries

    def get(self, key: TKey) -> TValue | None:
        entry = self._items.get(key)
        if entry is None:
            return None
        value, expires_at = entry
        if self._clock() >= expires_at:
            self._items.pop(key, None)
            return None
        self._items.move_to_end(key)
        return value

    def contains_unexpired(self, key: TKey) -> bool:
        return self.get(key) is not None

    def set(self, key: TKey, value: TValue, *, ttl_seconds: float | None = None) -> None:
        ttl = self._ttl_seconds if ttl_seconds is None else ttl_seconds
        if not math.isfinite(ttl):
            raise ValueError("ttl_seconds must be finite")
        if ttl <= 0.0:
            self._items.pop(key, None)
            return
        expires_at = self._clock() + ttl
        self._items[key] = (value, expires_at)
        self._items.move_to_end(key)
        while len(self._items) > self._max_entries:
            self._items.popitem(last=False)

    def purge_expired(self) -> int:
        now = self._clock()
        expired_keys = [k for k, (_, exp) in self._items.items() if now >= exp]
        for k in expired_keys:
            self._items.pop(k, None)
        return len(expired_keys)

    def delete(self, key: TKey) -> bool:
        return self._items.pop(key, None) is not None

    def delete_matching(self, predicate: Callable[[TKey], bool]) -> int:
        matched = [k for k in self._items if predicate(k)]
        for k in matched:
            self._items.pop(k, None)
        return len(matched)

    def clear(self) -> None:
        self._items.clear()

    def __len__(self) -> int:
        return len(self._items)


def _normalize_scope(isolation_scope: str) -> str:
    clean = isolation_scope.strip()
    if not clean:
        raise ValueError("isolation_scope must be non-empty")
    return clean


class L1LruPrincipalCache:
    """Scope-isolated 4-bucket bounded L1 cache implementing PrincipalCachePort.

    - Principals, org-unit chains, and roles are keyed by ``(isolation_scope, entity_id)``
      so multi-tenant pods can never suffer cross-scope cache poisoning.
    - Revoked JTIs are strictly bounded by both ``max_revoked_jtis`` (per scope) and
      ``max_total_revoked_jtis`` (global pod RAM ceiling), with TTL-bounded self-healing
      fail-closed overflow latches and O(1)/bounded scope reclamation.
    """

    def __init__(
        self,
        *,
        principal_ttl_seconds: float = 60.0,
        org_unit_ttl_seconds: float = 60.0,
        role_ttl_seconds: float = 60.0,
        jti_revocation_ttl_seconds: float = 3600.0,
        max_principals: int = 50_000,
        max_org_units: int = 10_000,
        max_roles: int = 10_000,
        max_revoked_jtis: int = 2_000,
        max_total_revoked_jtis: int = 100_000,
        max_revocation_scopes: int = 10_000,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if isinstance(max_revoked_jtis, bool) or max_revoked_jtis <= 0:
            raise ValueError("max_revoked_jtis must be a positive integer")
        if isinstance(max_total_revoked_jtis, bool) or max_total_revoked_jtis <= 0:
            raise ValueError("max_total_revoked_jtis must be a positive integer")
        if isinstance(max_revocation_scopes, bool) or max_revocation_scopes <= 0:
            raise ValueError("max_revocation_scopes must be a positive integer")
        if not math.isfinite(jti_revocation_ttl_seconds) or jti_revocation_ttl_seconds <= 0.0:
            raise ValueError("jti_revocation_ttl_seconds must be finite and positive")
        self._clock = clock
        self._jti_ttl_seconds = jti_revocation_ttl_seconds
        self._max_revoked_jtis = max_revoked_jtis
        self._max_total_revoked_jtis = max_total_revoked_jtis
        self._max_revocation_scopes = max_revocation_scopes
        self._principals = BoundedTtlLru[tuple[str, str], PrincipalSnapshotDTO](
            max_entries=max_principals,
            ttl_seconds=principal_ttl_seconds,
            clock=clock,
        )
        self._org_units = BoundedTtlLru[tuple[str, str], tuple[OrgUnitNodeDTO, ...]](
            max_entries=max_org_units,
            ttl_seconds=org_unit_ttl_seconds,
            clock=clock,
        )
        self._roles = BoundedTtlLru[tuple[str, str], RoleDefinitionDTO](
            max_entries=max_roles,
            ttl_seconds=role_ttl_seconds,
            clock=clock,
        )
        self._revoked_jtis_by_scope: OrderedDict[str, BoundedTtlLru[str, bool]] = OrderedDict()
        self._total_revoked_jtis = 0
        self._overflow_until_by_scope: dict[str, float] = {}
        self._global_overflow_until: float | None = None

    def get_principal(
        self, user_id: str, *, isolation_scope: str = DEFAULT_ISOLATION_SCOPE
    ) -> PrincipalSnapshotDTO | None:
        return self._principals.get((_normalize_scope(isolation_scope), user_id))

    def set_principal(
        self,
        user_id: str,
        snapshot: PrincipalSnapshotDTO,
        *,
        isolation_scope: str = DEFAULT_ISOLATION_SCOPE,
    ) -> None:
        self._principals.set((_normalize_scope(isolation_scope), user_id), snapshot)

    def invalidate_principal(
        self, user_id: str, *, isolation_scope: str = DEFAULT_ISOLATION_SCOPE
    ) -> None:
        self._principals.delete((_normalize_scope(isolation_scope), user_id))

    def get_org_unit_chain(
        self, org_unit_id: str, *, isolation_scope: str = DEFAULT_ISOLATION_SCOPE
    ) -> tuple[OrgUnitNodeDTO, ...] | None:
        return self._org_units.get((_normalize_scope(isolation_scope), org_unit_id))

    def set_org_unit_chain(
        self,
        org_unit_id: str,
        chain: tuple[OrgUnitNodeDTO, ...],
        *,
        isolation_scope: str = DEFAULT_ISOLATION_SCOPE,
    ) -> None:
        self._org_units.set((_normalize_scope(isolation_scope), org_unit_id), chain)

    def invalidate_org_unit_chain(
        self, org_unit_id: str, *, isolation_scope: str = DEFAULT_ISOLATION_SCOPE
    ) -> None:
        self._org_units.delete((_normalize_scope(isolation_scope), org_unit_id))

    def get_role(
        self, role_id: str, *, isolation_scope: str = DEFAULT_ISOLATION_SCOPE
    ) -> RoleDefinitionDTO | None:
        return self._roles.get((_normalize_scope(isolation_scope), role_id))

    def set_role(
        self,
        role_id: str,
        role: RoleDefinitionDTO,
        *,
        isolation_scope: str = DEFAULT_ISOLATION_SCOPE,
    ) -> None:
        self._roles.set((_normalize_scope(isolation_scope), role_id), role)

    def invalidate_role(
        self, role_id: str, *, isolation_scope: str = DEFAULT_ISOLATION_SCOPE
    ) -> None:
        self._roles.delete((_normalize_scope(isolation_scope), role_id))

    def _is_global_overflow_active(self) -> bool:
        if self._global_overflow_until is None:
            return False
        if self._clock() >= self._global_overflow_until:
            self._global_overflow_until = None
            return False
        return True

    def _is_scope_overflow_active(self, scope: str) -> bool:
        until = self._overflow_until_by_scope.get(scope)
        if until is None:
            return False
        if self._clock() >= until:
            self._overflow_until_by_scope.pop(scope, None)
            return False
        return True

    def _latch_scope_overflow(self, scope: str, ttl_seconds: float) -> None:
        until = self._clock() + ttl_seconds
        prev = self._overflow_until_by_scope.get(scope)
        if prev is None or until > prev:
            self._overflow_until_by_scope[scope] = until

    def _latch_global_overflow(self, ttl_seconds: float) -> None:
        until = self._clock() + ttl_seconds
        if self._global_overflow_until is None or until > self._global_overflow_until:
            self._global_overflow_until = until

    def _reclaim_oldest_scopes_bounded(self, *, preserve_scope: str | None = None) -> None:
        """Reclaim expired entries from at most ``_MAX_SCOPE_RECLAIM_PER_OP`` oldest scopes."""
        empty_keys: list[str] = []
        for idx, (key, bucket) in enumerate(self._revoked_jtis_by_scope.items()):
            if idx >= _MAX_SCOPE_RECLAIM_PER_OP:
                break
            before = len(bucket)
            bucket.purge_expired()
            self._total_revoked_jtis -= before - len(bucket)
            if (
                key != preserve_scope
                and len(bucket) == 0
                and not self._is_scope_overflow_active(key)
            ):
                empty_keys.append(key)
        for key in empty_keys:
            self._revoked_jtis_by_scope.pop(key, None)

    @property
    def revocation_overflow(self) -> bool:
        """True if any active scope or global revocation latch is currently tripped."""
        if self._is_global_overflow_active():
            return True
        now = self._clock()
        expired = [k for k, until in self._overflow_until_by_scope.items() if now >= until]
        for k in expired:
            self._overflow_until_by_scope.pop(k, None)
        return bool(self._overflow_until_by_scope)

    def is_revocation_overflowed(self, *, isolation_scope: str = DEFAULT_ISOLATION_SCOPE) -> bool:
        """True if the specified isolation scope currently fails closed due to JTI cap overflow."""
        scope = _normalize_scope(isolation_scope)
        return self._is_global_overflow_active() or self._is_scope_overflow_active(scope)

    def is_jti_revoked(self, jti: str, *, isolation_scope: str = DEFAULT_ISOLATION_SCOPE) -> bool:
        scope = _normalize_scope(isolation_scope)
        if self.is_revocation_overflowed(isolation_scope=scope):
            return True
        bucket = self._revoked_jtis_by_scope.get(scope)
        if bucket is None:
            return False
        before = len(bucket)
        revoked = bucket.get(jti) is True
        self._total_revoked_jtis -= before - len(bucket)
        self._revoked_jtis_by_scope.move_to_end(scope)
        return revoked

    def _get_or_create_jti_bucket(
        self, scope: str, *, effective_ttl: float
    ) -> BoundedTtlLru[str, bool] | None:
        existing = self._revoked_jtis_by_scope.get(scope)
        if existing is not None:
            self._revoked_jtis_by_scope.move_to_end(scope)
            return existing
        if len(self._revoked_jtis_by_scope) >= self._max_revocation_scopes:
            self._reclaim_oldest_scopes_bounded()
        if len(self._revoked_jtis_by_scope) >= self._max_revocation_scopes:
            self._latch_global_overflow(effective_ttl)
            logger.error(
                "authz_jti_revocation_scope_table_overflow",
                max_revocation_scopes=self._max_revocation_scopes,
                isolation_scope=scope,
            )
            return None
        created = BoundedTtlLru[str, bool](
            max_entries=self._max_revoked_jtis,
            ttl_seconds=self._jti_ttl_seconds,
            clock=self._clock,
        )
        self._revoked_jtis_by_scope[scope] = created
        return created

    def revoke_jti(
        self,
        jti: str,
        *,
        ttl_seconds: float | None = None,
        isolation_scope: str = DEFAULT_ISOLATION_SCOPE,
    ) -> None:
        scope = _normalize_scope(isolation_scope)
        effective_ttl = self._jti_ttl_seconds if ttl_seconds is None else ttl_seconds
        if not math.isfinite(effective_ttl):
            raise ValueError("ttl_seconds must be finite")
        if effective_ttl <= 0.0:
            bucket = self._revoked_jtis_by_scope.get(scope)
            if bucket is not None and bucket.delete(jti):
                self._total_revoked_jtis -= 1
            return

        bucket = self._get_or_create_jti_bucket(scope, effective_ttl=effective_ttl)
        if bucket is None:
            return

        before_check = len(bucket)
        already_present = bucket.contains_unexpired(jti)
        self._total_revoked_jtis -= before_check - len(bucket)

        if not already_present:
            if len(bucket) >= bucket.max_entries:
                before_purge = len(bucket)
                bucket.purge_expired()
                self._total_revoked_jtis -= before_purge - len(bucket)
                if len(bucket) >= bucket.max_entries:
                    self._latch_scope_overflow(scope, effective_ttl)
                    logger.error(
                        "authz_jti_revocation_cache_overflow",
                        isolation_scope=scope,
                        max_revoked_jtis=bucket.max_entries,
                    )
                    return
            if self._total_revoked_jtis >= self._max_total_revoked_jtis:
                self._reclaim_oldest_scopes_bounded(preserve_scope=scope)
                if self._total_revoked_jtis >= self._max_total_revoked_jtis:
                    if len(bucket) == 0 and not self._is_scope_overflow_active(scope):
                        self._revoked_jtis_by_scope.pop(scope, None)
                    self._latch_global_overflow(effective_ttl)
                    logger.error(
                        "authz_jti_revocation_global_cap_overflow",
                        isolation_scope=scope,
                        max_total_revoked_jtis=self._max_total_revoked_jtis,
                    )
                    return

        before_set = len(bucket)
        bucket.set(jti, True, ttl_seconds=effective_ttl)
        self._total_revoked_jtis += len(bucket) - before_set

    def clear_scope(self, isolation_scope: str) -> None:
        """Invalidate all cached principals, orgs, roles, and revocations for a single scope."""
        scope = _normalize_scope(isolation_scope)
        self._principals.delete_matching(lambda k: k[0] == scope)
        self._org_units.delete_matching(lambda k: k[0] == scope)
        self._roles.delete_matching(lambda k: k[0] == scope)
        removed = self._revoked_jtis_by_scope.pop(scope, None)
        if removed is not None:
            self._total_revoked_jtis -= len(removed)
        self._overflow_until_by_scope.pop(scope, None)

    def clear(self) -> None:
        self._principals.clear()
        self._org_units.clear()
        self._roles.clear()
        self._revoked_jtis_by_scope.clear()
        self._total_revoked_jtis = 0
        self._overflow_until_by_scope.clear()
        self._global_overflow_until = None
