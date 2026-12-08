"""Bounded L1 LRU + TTL in-process cache for Local PDP principals, orgs, roles & revoked JTIs."""

from __future__ import annotations

import math
import time
from collections import OrderedDict
from collections.abc import Callable

import structlog

from authz.domain import OrgUnitNodeDTO, PrincipalSnapshotDTO, RoleDefinitionDTO

logger = structlog.get_logger(__name__)


class BoundedTtlLru[TValue]:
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
        self._items: OrderedDict[str, tuple[TValue, float]] = OrderedDict()

    @property
    def max_entries(self) -> int:
        return self._max_entries

    def get(self, key: str) -> TValue | None:
        entry = self._items.get(key)
        if entry is None:
            return None
        value, expires_at = entry
        if self._clock() >= expires_at:
            self._items.pop(key, None)
            return None
        self._items.move_to_end(key)
        return value

    def contains_unexpired(self, key: str) -> bool:
        return self.get(key) is not None

    def set(self, key: str, value: TValue, *, ttl_seconds: float | None = None) -> None:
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

    def delete(self, key: str) -> None:
        self._items.pop(key, None)

    def clear(self) -> None:
        self._items.clear()

    def __len__(self) -> int:
        return len(self._items)


class L1LruPrincipalCache:
    """4-bucket bounded L1 cache implementing PrincipalCachePort (principals, orgs, roles, JTIs)."""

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
        max_revoked_jtis: int = 100_000,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._principals = BoundedTtlLru[PrincipalSnapshotDTO](
            max_entries=max_principals,
            ttl_seconds=principal_ttl_seconds,
            clock=clock,
        )
        self._org_units = BoundedTtlLru[tuple[OrgUnitNodeDTO, ...]](
            max_entries=max_org_units,
            ttl_seconds=org_unit_ttl_seconds,
            clock=clock,
        )
        self._roles = BoundedTtlLru[RoleDefinitionDTO](
            max_entries=max_roles,
            ttl_seconds=role_ttl_seconds,
            clock=clock,
        )
        self._revoked_jtis = BoundedTtlLru[bool](
            max_entries=max_revoked_jtis,
            ttl_seconds=jti_revocation_ttl_seconds,
            clock=clock,
        )
        self._revocation_overflow = False

    def get_principal(self, user_id: str) -> PrincipalSnapshotDTO | None:
        return self._principals.get(user_id)

    def set_principal(self, user_id: str, snapshot: PrincipalSnapshotDTO) -> None:
        self._principals.set(user_id, snapshot)

    def invalidate_principal(self, user_id: str) -> None:
        self._principals.delete(user_id)

    def get_org_unit_chain(self, org_unit_id: str) -> tuple[OrgUnitNodeDTO, ...] | None:
        return self._org_units.get(org_unit_id)

    def set_org_unit_chain(self, org_unit_id: str, chain: tuple[OrgUnitNodeDTO, ...]) -> None:
        self._org_units.set(org_unit_id, chain)

    def invalidate_org_unit_chain(self, org_unit_id: str) -> None:
        self._org_units.delete(org_unit_id)

    def get_role(self, role_id: str) -> RoleDefinitionDTO | None:
        return self._roles.get(role_id)

    def set_role(self, role_id: str, role: RoleDefinitionDTO) -> None:
        self._roles.set(role_id, role)

    def invalidate_role(self, role_id: str) -> None:
        self._roles.delete(role_id)

    @property
    def revocation_overflow(self) -> bool:
        """True if live JTI revocations exceeded max_revoked_jtis (cache fails closed)."""
        return self._revocation_overflow

    def is_jti_revoked(self, jti: str) -> bool:
        if self._revocation_overflow:
            return True
        return self._revoked_jtis.get(jti) is True

    def revoke_jti(self, jti: str, *, ttl_seconds: float | None = None) -> None:
        if ttl_seconds is not None:
            if not math.isfinite(ttl_seconds):
                raise ValueError("ttl_seconds must be finite")
            if ttl_seconds <= 0.0:
                self._revoked_jtis.delete(jti)
                return
        if not self._revoked_jtis.contains_unexpired(jti) and (
            len(self._revoked_jtis) >= self._revoked_jtis.max_entries
        ):
            self._revoked_jtis.purge_expired()
            if len(self._revoked_jtis) >= self._revoked_jtis.max_entries:
                self._revocation_overflow = True
                logger.error(
                    "authz_jti_revocation_cache_overflow",
                    max_revoked_jtis=self._revoked_jtis.max_entries,
                )
                return
        self._revoked_jtis.set(jti, True, ttl_seconds=ttl_seconds)

    def clear(self) -> None:
        self._principals.clear()
        self._org_units.clear()
        self._roles.clear()
        self._revoked_jtis.clear()
        self._revocation_overflow = False
