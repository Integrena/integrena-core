"""Repository Protocols for immutable operator audit logs and inbound raw event audit."""

from __future__ import annotations

from datetime import datetime
from typing import Protocol

from audit.domain import OperatorAuditEntry, RawEventAudit
from seedwork import DomainError, Result


class AuditLogRepositoryPort(Protocol):
    """Append-only immutable operator audit trail repository port."""

    async def append(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]: ...

    async def list_recent(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[OperatorAuditEntry, ...]: ...

    async def count_recent(
        self,
        *,
        actor_subject: str | None = None,
        action: str | None = None,
        resource_type: str | None = None,
        resource_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
    ) -> int: ...


class RawEventAuditRepositoryPort(Protocol):
    """Port for inbound transactional raw request/response audit persistence."""

    async def get_by_id(self, event_id: str) -> RawEventAudit | None: ...

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None: ...

    async def get_by_dedup_key(
        self,
        *,
        source_system: str,
        event_type: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None: ...

    async def get_by_source_and_dedup_key(
        self,
        *,
        source_system: str,
        external_dedup_key: str,
    ) -> RawEventAudit | None: ...

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]: ...


class RawEventAuditQueryPort(Protocol):
    """CQRS read-side query port for inbound raw event audit correlation lookups."""

    async def get_by_id(self, event_id: str) -> RawEventAudit | None: ...

    async def get_by_correlation_id(self, correlation_id: str) -> RawEventAudit | None: ...
