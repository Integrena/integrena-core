"""Shared typed fakes and helpers for transport, ledger, and outbound connector unit tests."""

from __future__ import annotations

import ipaddress
import ssl
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime

import httpcore

from delivery_ledger import (
    DeliveryClaimOutcome,
    DeliveryClaimResult,
    DeliveryLedgerEntry,
    DeliveryStatus,
    IdempotencyPayloadMismatchError,
)
from entity_map import GlobalEntityMapEntry
from security import IpAddress
from security.http_ssrf import SocketOption
from seedwork import ConflictError, DomainError, NotFoundError, Result


class StaticResolver:
    def __init__(self, overrides: Mapping[str, tuple[IpAddress, ...]] | None = None) -> None:
        self._overrides = dict(overrides or {})

    def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]:
        if hostname in self._overrides:
            return self._overrides[hostname]
        if hostname == "imds.evil.example":
            return (ipaddress.ip_address("169.254.169.254"),)
        return (ipaddress.ip_address("93.184.216.34"),)


class InMemoryDeliveryLedgerRepo:
    def __init__(self) -> None:
        self.by_key: dict[str, DeliveryLedgerEntry] = {}
        self.by_id: dict[str, DeliveryLedgerEntry] = {}

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        return self.by_id.get(delivery_id)

    async def get_by_idempotency_key(self, idempotency_key: str) -> DeliveryLedgerEntry | None:
        return self.by_key.get(idempotency_key)

    async def list_by_source_ref(
        self,
        *,
        source_ref_type: str,
        source_ref_id: str,
        limit: int = 500,
    ) -> Sequence[DeliveryLedgerEntry]:
        clean_type = str(source_ref_type).strip().upper()
        return [
            e
            for e in self.by_key.values()
            if e.source_ref_type == clean_type and e.source_ref_id == source_ref_id
        ][:limit]

    async def claim_in_flight(
        self,
        entry: DeliveryLedgerEntry,
        *,
        now_utc: datetime | None = None,
    ) -> Result[DeliveryClaimResult, DomainError]:
        current = (now_utc or entry.created_at_utc).astimezone(UTC)
        existing = self.by_key.get(entry.idempotency_key)
        if existing is None:
            self.by_key[entry.idempotency_key] = entry
            self.by_id[entry.id] = entry
            return Result.ok(
                DeliveryClaimResult(entry=entry, outcome=DeliveryClaimOutcome.CLAIMED_NEW)
            )
        if existing.payload_sha256 != entry.payload_sha256:
            return Result.fail(
                IdempotencyPayloadMismatchError(
                    code="IDEMPOTENCY_KEY_PAYLOAD_MISMATCH",
                    message="payload mismatch",
                    remediation_hint="use new key",
                )
            )
        if existing.status is DeliveryStatus.DELIVERED:
            return Result.ok(
                DeliveryClaimResult(entry=existing, outcome=DeliveryClaimOutcome.ALREADY_DELIVERED)
            )
        if existing.status is DeliveryStatus.IN_FLIGHT:
            outcome = (
                DeliveryClaimOutcome.STALE_IN_FLIGHT_REQUIRES_RECONCILIATION
                if existing.is_lease_expired(now_utc=current)
                else DeliveryClaimOutcome.ALREADY_IN_FLIGHT
            )
            return Result.ok(DeliveryClaimResult(entry=existing, outcome=outcome))
        reclaimed = existing.reclaim_in_flight(
            claimed_at_utc=current,
            request_payload_json=entry.request_payload_json,
            outbound_payload_uri=entry.outbound_payload_uri,
        ).unwrap()
        self.by_key[reclaimed.idempotency_key] = reclaimed
        self.by_id[reclaimed.id] = reclaimed
        return Result.ok(
            DeliveryClaimResult(
                entry=reclaimed, outcome=DeliveryClaimOutcome.RECLAIMED_AFTER_FAILURE
            )
        )

    async def update_final(
        self, entry: DeliveryLedgerEntry
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        existing = self.by_id.get(entry.id)
        if existing is not None and existing.status is DeliveryStatus.DELIVERED:
            return Result.fail(
                ConflictError(
                    code="DELIVERY_ALREADY_FINALIZED",
                    message="already delivered",
                    remediation_hint="immutable",
                )
            )
        self.by_key[entry.idempotency_key] = entry
        self.by_id[entry.id] = entry
        return Result.ok(entry)


class InMemoryGemRepo:
    def __init__(self, *, fail_upsert: bool = False) -> None:
        self.entries: dict[tuple[str, str, str], GlobalEntityMapEntry] = {}
        self.fail_upsert = fail_upsert

    async def resolve_canonical_id(
        self,
        *,
        entity_type: str,
        external_system: str,
        external_id: str,
    ) -> GlobalEntityMapEntry | None:
        clean_type = str(entity_type).strip().upper()
        for e in self.entries.values():
            if (
                e.entity_type == clean_type
                and e.external_system == external_system
                and e.external_id == external_id
            ):
                return e
        return None

    async def resolve_external_id(
        self,
        *,
        entity_type: str,
        canonical_id: str,
        external_system: str,
    ) -> GlobalEntityMapEntry | None:
        return self.entries.get((str(entity_type).strip().upper(), canonical_id, external_system))

    async def list_for_canonical(
        self,
        *,
        entity_type: str,
        canonical_id: str,
    ) -> Sequence[GlobalEntityMapEntry]:
        clean_type = str(entity_type).strip().upper()
        return [
            e
            for e in self.entries.values()
            if e.entity_type == clean_type and e.canonical_id == canonical_id
        ]

    async def upsert(
        self, entry: GlobalEntityMapEntry
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        if self.fail_upsert:
            return Result.fail(
                ConflictError(
                    code="GEM_CONFLICT",
                    message="simulated post-delivery GEM failure",
                    remediation_hint="reconcile",
                )
            )
        key = (entry.entity_type, entry.canonical_id, entry.external_system)
        existing = self.entries.get(key)
        if existing is not None and existing.external_id != entry.external_id:
            return Result.fail(
                ConflictError(
                    code="GEM_EXTERNAL_ID_IMMUTABLE",
                    message=(
                        f"Existing external_id '{existing.external_id}' cannot be silently "
                        f"overwritten with '{entry.external_id}'."
                    ),
                    remediation_hint="Use reassign_external_id().",
                )
            )
        self.entries[key] = entry
        return Result.ok(entry)

    async def reassign_external_id(
        self,
        *,
        entity_type: str,
        canonical_id: str,
        external_system: str,
        new_external_id: str,
        updated_at_utc: datetime,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        clean_type = str(entity_type).strip().upper()
        existing = self.entries.get((clean_type, canonical_id, external_system))
        if existing is None:
            return Result.fail(
                NotFoundError(code="GEM_NOT_FOUND", message="missing", remediation_hint="upsert")
            )
        updated = existing.with_reassigned_external_id(
            new_external_id=new_external_id, updated_at_utc=updated_at_utc
        ).unwrap()
        self.entries[(clean_type, canonical_id, external_system)] = updated
        return Result.ok(updated)


class DummyAsyncNetworkStream(httpcore.AsyncNetworkStream):
    async def read(
        self,
        max_bytes: int,
        timeout: float | None = None,  # noqa: ASYNC109  # Required by httpcore.AsyncNetworkStream LSP signature
    ) -> bytes:
        _ = (max_bytes, timeout)
        return b""

    async def write(
        self,
        buffer: bytes,
        timeout: float | None = None,  # noqa: ASYNC109  # Required by httpcore.AsyncNetworkStream LSP signature
    ) -> None:
        _ = (buffer, timeout)

    async def aclose(self) -> None:
        return None

    async def start_tls(
        self,
        ssl_context: ssl.SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,  # noqa: ASYNC109  # Required by httpcore.AsyncNetworkStream LSP signature
    ) -> httpcore.AsyncNetworkStream:
        _ = (ssl_context, server_hostname, timeout)
        return self

    def get_extra_info(self, info: str) -> object:
        _ = info
        return None


class DualStackBackend(httpcore.AsyncNetworkBackend):
    def __init__(self, fail_hosts: set[str]) -> None:
        self.attempted_hosts: list[str] = []
        self._fail_hosts = fail_hosts

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,  # noqa: ASYNC109  # Required by httpcore.AsyncNetworkBackend LSP signature
        local_address: str | None = None,
        socket_options: Iterable[SocketOption] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        _ = (port, timeout, local_address, socket_options)
        self.attempted_hosts.append(host)
        if host in self._fail_hosts:
            raise httpcore.ConnectError(f"unreachable {host}")
        return DummyAsyncNetworkStream()

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,  # noqa: ASYNC109  # Required by httpcore.AsyncNetworkBackend LSP signature
        socket_options: Iterable[SocketOption] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        _ = (path, timeout, socket_options)
        raise httpcore.ConnectError("unix disabled")

    async def sleep(self, seconds: float) -> None:
        _ = seconds


def utc(hour: int = 0) -> datetime:
    return datetime(2026, 11, 1, hour, 0, tzinfo=UTC)
