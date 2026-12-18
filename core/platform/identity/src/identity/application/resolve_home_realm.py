"""Open-Closed Home Realm Discovery (HRD) Use Case."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

import structlog

from identity.domain import HomeRealmDecision
from identity.ports import FallbackHomeRealmResolverPort, HomeRealmResolverPort

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class ResolveHomeRealmCommand:
    """Co-located CQRS query command for unauthenticated Home Realm Discovery."""

    email: str


class ResolveHomeRealmUseCase:
    """Dispatches Home Realm Discovery across ordered strategies with anti-enumeration fallback."""

    def __init__(
        self,
        *,
        resolvers: Sequence[HomeRealmResolverPort],
        fallback: FallbackHomeRealmResolverPort,
    ) -> None:
        self._resolvers = tuple(resolvers)
        self._fallback = fallback

    async def execute(self, command: ResolveHomeRealmCommand) -> HomeRealmDecision:
        clean_email = command.email.strip().lower()
        domain = clean_email.rsplit("@", maxsplit=1)[1] if "@" in clean_email else ""
        for resolver in self._resolvers:
            decision = await resolver.resolve(email=clean_email, domain=domain)
            if decision is not None:
                logger.info(
                    "hrd_resolved",
                    strategy=resolver.name,
                    realm=decision.realm,
                    require_sso=decision.require_sso,
                )
                return decision

        decision = self._fallback.resolve(email=clean_email, domain=domain)
        logger.info("hrd_resolved", strategy=self._fallback.name, realm=decision.realm)
        return decision


__all__ = ["ResolveHomeRealmCommand", "ResolveHomeRealmUseCase"]
