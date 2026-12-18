"""Connector-owned declarative manifests and vertical-agnostic discovery catalog."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Protocol

from connections.domain import (
    ConnectionAuthType,
    ConnectionProtocol,
    PlatformConnectionCategory,
)
from seedwork import JsonDict


@dataclass(frozen=True)
class DiscoveredEntityField:
    """Single field schema reported by an external system during entity discovery."""

    name: str
    field_type: str
    nullable: bool = True


@dataclass(frozen=True)
class DiscoveredEntitySchema:
    """Entity metadata discovered from an external endpoint or connector manifest."""

    name: str
    canonical_entity_type: str | None
    primary_key: str
    description: str = ""
    fields: tuple[DiscoveredEntityField, ...] = field(default_factory=tuple)

    def to_schema_json(self) -> JsonDict:
        """Serialize discovered entity metadata into a JSON-safe dict for persistence."""
        return {
            "primary_key": self.primary_key,
            "description": self.description,
            "fields": [
                {
                    "name": item.name,
                    "field_type": item.field_type,
                    "nullable": item.nullable,
                }
                for item in self.fields
            ],
        }


@dataclass(frozen=True)
class ConnectorCatalogItemDto:
    """Connector-owned declarative manifest for the Connections Hub and discovery fallback."""

    vendor: str
    name: str
    category: str
    protocol: ConnectionProtocol
    description: str
    default_auth_type: ConnectionAuthType
    supports_discovery: bool = True
    supports_webhooks: bool = True
    sample_endpoint_url: str = ""
    vendor_aliases: tuple[str, ...] = ()
    fallback_entities: tuple[DiscoveredEntitySchema, ...] = ()


class EntityDiscoveryCatalogPort(Protocol):
    """Port supplying canonical entity normalization and connector-owned fallback schemas."""

    def normalize_canonical_entity_type(self, raw_type: str) -> str | None: ...

    def fallback_entities_for_vendor(self, vendor: str) -> tuple[DiscoveredEntitySchema, ...]: ...


class EmptyDiscoveryCatalog:
    """Fail-closed default Layer-1 catalog (zero known canonical types, zero vendor fallbacks)."""

    def normalize_canonical_entity_type(self, raw_type: str) -> str | None:
        _ = raw_type
        return None

    def fallback_entities_for_vendor(self, vendor: str) -> tuple[DiscoveredEntitySchema, ...]:
        _ = vendor
        return ()


class ManifestDiscoveryCatalog:
    """Vertical-agnostic discovery catalog built automatically from connector manifests."""

    def __init__(
        self,
        connectors: Sequence[ConnectorCatalogItemDto],
        *,
        canonical_entity_types: AbstractSet[str] = frozenset(),
    ) -> None:
        normalized_types: set[str] = set()
        for raw_type in canonical_entity_types:
            clean = raw_type.strip().upper()
            if not clean:
                raise ValueError("canonical_entity_types must not contain empty tokens.")
            normalized_types.add(clean)
        self._canonical_entity_types: frozenset[str] = frozenset(normalized_types)

        fallbacks: dict[str, tuple[DiscoveredEntitySchema, ...]] = {}
        owners: dict[str, str] = {}
        for connector in connectors:
            primary_key = connector.vendor.strip().lower()
            if not primary_key:
                raise ValueError("ConnectorCatalogItemDto.vendor must be non-empty.")
            for entity in connector.fallback_entities:
                if not entity.name.strip():
                    raise ValueError(
                        f"Connector '{primary_key}' declared a fallback entity with an empty name."
                    )
                if (
                    self._canonical_entity_types
                    and entity.canonical_entity_type is not None
                    and entity.canonical_entity_type.strip().upper()
                    not in self._canonical_entity_types
                ):
                    raise ValueError(
                        f"Connector '{primary_key}' fallback entity '{entity.name}' references "
                        f"unregistered canonical_entity_type '{entity.canonical_entity_type}'."
                    )
            keys = (primary_key, *(alias.strip().lower() for alias in connector.vendor_aliases))
            seen_in_connector: set[str] = set()
            for key in keys:
                if not key:
                    raise ValueError(f"Connector '{primary_key}' declared an empty vendor alias.")
                if key in seen_in_connector:
                    raise ValueError(
                        f"Connector '{primary_key}' declared duplicate vendor alias '{key}'."
                    )
                seen_in_connector.add(key)
                if key in owners:
                    raise ValueError(
                        f"Conflicting connector discovery key '{key}' claimed by both "
                        f"'{owners[key]}' and '{primary_key}'."
                    )
                owners[key] = primary_key
                fallbacks[key] = tuple(connector.fallback_entities)
        self._fallbacks_by_vendor: Mapping[str, tuple[DiscoveredEntitySchema, ...]] = (
            MappingProxyType(fallbacks)
        )

    def normalize_canonical_entity_type(self, raw_type: str) -> str | None:
        candidate = raw_type.strip().upper()
        return candidate if candidate in self._canonical_entity_types else None

    def fallback_entities_for_vendor(self, vendor: str) -> tuple[DiscoveredEntitySchema, ...]:
        return self._fallbacks_by_vendor.get(vendor.strip().lower(), ())


PLATFORM_CONNECTOR_CATALOG: tuple[ConnectorCatalogItemDto, ...] = (
    ConnectorCatalogItemDto(
        vendor="generic_rest",
        name="HTTP / REST API",
        category=PlatformConnectionCategory.GENERIC,
        protocol=ConnectionProtocol.REST,
        description=(
            "Connect any enterprise or partner system via REST API and live entity discovery."
        ),
        default_auth_type=ConnectionAuthType.API_KEY,
        sample_endpoint_url="https://api.cell.internal",
    ),
    ConnectorCatalogItemDto(
        vendor="kafka",
        name="Apache Kafka / Redpanda",
        category=PlatformConnectionCategory.MESSAGING,
        protocol=ConnectionProtocol.KAFKA,
        description=(
            "Distributed event streaming broker for high-throughput telemetry and async command buses."
        ),
        default_auth_type=ConnectionAuthType.NONE,
        supports_discovery=False,
        supports_webhooks=False,
        sample_endpoint_url="redpanda:9092",
    ),
    ConnectorCatalogItemDto(
        vendor="sftp",
        name="SFTP File Gateway",
        category=PlatformConnectionCategory.GATEWAY,
        protocol=ConnectionProtocol.SFTP,
        description=(
            "Secure SSH File Transfer Protocol gateway for scheduled batch file drops and extracts."
        ),
        default_auth_type=ConnectionAuthType.BASIC,
        supports_discovery=False,
        supports_webhooks=False,
        sample_endpoint_url="sftp://files.cell.internal:22/drops",
    ),
    ConnectorCatalogItemDto(
        vendor="webhook",
        name="Webhook Gateway",
        category=PlatformConnectionCategory.GATEWAY,
        protocol=ConnectionProtocol.WEBHOOK,
        description=(
            "Passive inbound HTTP ingress gateway receiving multiplexed DATA sync pushes "
            "and COMMAND workflow triggers."
        ),
        default_auth_type=ConnectionAuthType.HMAC,
        supports_discovery=False,
        supports_webhooks=True,
        sample_endpoint_url="https://api.cell.internal/api/v1/ingress/partner",
    ),
)

__all__ = [
    "PLATFORM_CONNECTOR_CATALOG",
    "ConnectorCatalogItemDto",
    "DiscoveredEntityField",
    "DiscoveredEntitySchema",
    "EmptyDiscoveryCatalog",
    "EntityDiscoveryCatalogPort",
    "ManifestDiscoveryCatalog",
]
