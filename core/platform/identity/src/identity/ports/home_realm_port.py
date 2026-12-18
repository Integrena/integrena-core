"""Hexagonal Ports for composable Home Realm Discovery (HRD) resolvers."""

from __future__ import annotations

from typing import Protocol

from identity.domain import HomeRealmDecision


class HomeRealmResolverPort(Protocol):
    """Async composable HRD strategy evaluated by ``ResolveHomeRealmUseCase``."""

    @property
    def name(self) -> str: ...

    async def resolve(self, *, email: str, domain: str) -> HomeRealmDecision | None: ...


class FallbackHomeRealmResolverPort(Protocol):
    """Unconditional fallback resolver ensuring non-enumerable global login routing."""

    @property
    def name(self) -> str: ...

    def resolve(self, *, email: str, domain: str) -> HomeRealmDecision: ...


__all__ = ["FallbackHomeRealmResolverPort", "HomeRealmResolverPort"]
