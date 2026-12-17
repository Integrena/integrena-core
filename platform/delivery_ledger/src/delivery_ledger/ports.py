"""Repository and executor Protocols for the Two-Phase Outbound Delivery Ledger."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime
from typing import Protocol

from delivery_ledger.domain import (
    DeliveryClaimResult,
    DeliveryExecutionRequest,
    DeliveryLedgerEntry,
    DeliveryReceipt,
    DeliveryStatus,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from seedwork import DomainError, JsonDict, Result


class DeliveryLedgerRepositoryPort(Protocol):
    """Port for Two-Phase idempotent Outbound Delivery Ledger persistence."""

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None: ...

    async def get_by_idempotency_key(self, idempotency_key: str) -> DeliveryLedgerEntry | None: ...

    async def list_by_source_ref(
        self,
        *,
        source_ref_type: str,
        source_ref_id: str,
        limit: int = 500,
    ) -> Sequence[DeliveryLedgerEntry]: ...

    async def claim_in_flight(
        self,
        entry: DeliveryLedgerEntry,
        *,
        now_utc: datetime | None = None,
    ) -> Result[DeliveryClaimResult, DomainError]: ...

    async def update_final(
        self, entry: DeliveryLedgerEntry
    ) -> Result[DeliveryLedgerEntry, DomainError]: ...


class DeliveryLedgerQueryPort(Protocol):
    """CQRS read-side query port for outbound delivery ledger search and pagination."""

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None: ...

    async def get_by_ids(self, delivery_ids: Sequence[str]) -> tuple[DeliveryLedgerEntry, ...]: ...

    async def list_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[DeliveryLedgerEntry, ...]: ...

    async def count_deliveries(
        self,
        *,
        target_system: str | None = None,
        status: DeliveryStatus | str | None = None,
        correlation_id: str | None = None,
        external_ack_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
    ) -> int: ...

    async def find_matching_queries(
        self, queries: Sequence[str], *, limit: int = 100
    ) -> tuple[DeliveryLedgerEntry, ...]: ...

    async def find_by_source_ref_type_and_payload_contains(
        self,
        *,
        source_ref_type: str,
        payload_patterns: Sequence[JsonDict],
        limit: int = 25,
    ) -> tuple[DeliveryLedgerEntry, ...]: ...


class DeliveryExecutorPort(Protocol):
    """Hexagonal Two-Phase Delivery Ledger executor port injected into connectors."""

    async def execute(
        self,
        request: DeliveryExecutionRequest,
        send_fn: Callable[
            [], Awaitable[Result[DeliveryTransportOutcome, DeliveryTransportFailure]]
        ],
    ) -> Result[DeliveryReceipt, DomainError]: ...
