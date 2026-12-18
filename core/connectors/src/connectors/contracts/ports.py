"""Hexagonal Protocols for Connector Clients, Streaming Parsers, and Registries."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from collections.abc import Set as AbstractSet
from typing import BinaryIO, Protocol

from connections.manifests import ConnectorCatalogItemDto, ManifestDiscoveryCatalog
from connectors.contracts.manifest import ConnectorManifest
from connectors.contracts.wire import (
    WireBatchDispatchRequest,
    WireEntityPage,
    WireOperationReceipt,
    WireOperationRequest,
    WireParsedRecord,
)
from seedwork import DomainError, Result


class ConnectorClientPort(Protocol):
    """Uniform domain-agnostic wire client contract satisfied by declarative and protocol clients."""

    @property
    def vendor(self) -> str: ...

    async def check_connection(self) -> Result[str, DomainError]: ...

    async def fetch_entity_page(
        self,
        entity_name: str,
        *,
        cursor: str | None = None,
        page_size: int = 100,
    ) -> Result[WireEntityPage, DomainError]: ...

    async def execute_operation(
        self, request: WireOperationRequest
    ) -> Result[WireOperationReceipt, DomainError]: ...

    async def deliver_batch(
        self, request: WireBatchDispatchRequest
    ) -> Result[WireOperationReceipt, DomainError]: ...


class WirePayloadParserPort(Protocol):
    """Streaming wire-format parser yielding raw ``WireParsedRecord`` items (zero vertical models)."""

    @property
    def vendor(self) -> str: ...

    def parse_stream(
        self,
        stream: BinaryIO,
        *,
        format_hint: str | None = None,
    ) -> Result[Iterator[WireParsedRecord], DomainError]: ...


class ConnectorManifestRegistryPort(Protocol):
    """API-safe read-only registry of lightweight ``ConnectorManifest`` declarations."""

    def list_manifests(self) -> tuple[ConnectorManifest, ...]: ...

    def get_manifest(self, vendor: str) -> ConnectorManifest | None: ...

    def catalog_items(self) -> tuple[ConnectorCatalogItemDto, ...]: ...

    def build_discovery_catalog(
        self,
        *,
        canonical_entity_types: AbstractSet[str] = frozenset(),
        source_entity_mappings: Mapping[tuple[str, str], str] | None = None,
    ) -> ManifestDiscoveryCatalog: ...


class ConnectorClientRegistryPort(Protocol):
    """Open-Closed runtime registry resolving auth-hydrated connector clients and parsers."""

    async def for_connection(
        self, connection_id: str
    ) -> Result[ConnectorClientPort, DomainError]: ...

    def manifest(self, vendor: str) -> ConnectorManifest | None: ...

    def resolve_parser(self, vendor: str) -> Result[WirePayloadParserPort, DomainError]: ...


__all__ = [
    "ConnectorClientPort",
    "ConnectorClientRegistryPort",
    "ConnectorManifestRegistryPort",
    "WirePayloadParserPort",
]
