"""Abstract repository ports for the generic Platform Policy Registry."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from policies.domain import Policy
from seedwork import DomainError, Result


@runtime_checkable
class PolicyRepositoryPort(Protocol):
    """Durable store for named, versioned policies of any registered policy_type."""

    async def get_by_id(self, policy_id: str) -> Policy | None: ...

    async def get_by_key(self, policy_key: str) -> Policy | None: ...

    async def list_policies(
        self,
        *,
        policy_type: str | None = None,
        active_only: bool = False,
    ) -> tuple[Policy, ...]: ...

    async def save(self, policy: Policy) -> Result[Policy, DomainError]: ...

    async def delete(self, policy_id: str) -> Result[bool, DomainError]: ...


@runtime_checkable
class TransactionalPolicyRepositoryPort(PolicyRepositoryPort, Protocol):
    """Session-scoped policy repository supporting caller-owned UoW row locks."""

    async def get_by_id_or_key_for_update(
        self, *, policy_id: str, policy_key: str
    ) -> Result[Policy | None, DomainError]: ...
