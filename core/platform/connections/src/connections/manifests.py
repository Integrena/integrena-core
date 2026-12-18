"""Connector-owned declarative manifests and vertical-agnostic discovery catalog."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field, replace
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

    def resolve_source_entity_mapping(self, vendor: str, source_entity_name: str) -> str | None: ...


class EmptyDiscoveryCatalog:
    """Fail-closed default Layer-1 catalog (zero known canonical types, zero vendor fallbacks)."""

    def normalize_canonical_entity_type(self, raw_type: str) -> str | None:
        _ = raw_type
        return None

    def fallback_entities_for_vendor(self, vendor: str) -> tuple[DiscoveredEntitySchema, ...]:
        _ = vendor
        return ()

    def resolve_source_entity_mapping(self, vendor: str, source_entity_name: str) -> str | None:
        _ = (vendor, source_entity_name)
        return None


def _normalize_canonical_types(canonical_entity_types: AbstractSet[str]) -> frozenset[str]:
    normalized: set[str] = set()
    for raw_type in canonical_entity_types:
        clean = raw_type.strip().upper()
        if not clean:
            raise ValueError("canonical_entity_types must not contain empty tokens.")
        normalized.add(clean)
    return frozenset(normalized)


def _normalize_source_mappings(
    source_entity_mappings: Mapping[tuple[str, str], str] | None,
    *,
    allowed_canonical_types: frozenset[str],
) -> dict[tuple[str, str], str]:
    normalized: dict[tuple[str, str], str] = {}
    if not source_entity_mappings:
        return normalized
    for (raw_vendor, raw_entity), raw_canonical in source_entity_mappings.items():
        v_key = raw_vendor.strip().lower()
        e_key = raw_entity.strip()
        c_val = raw_canonical.strip().upper()
        if not v_key or not e_key or not c_val:
            raise ValueError("source_entity_mappings keys and values must be non-empty.")
        if allowed_canonical_types and c_val not in allowed_canonical_types:
            raise ValueError(
                f"source_entity_mappings ({v_key!r}, {e_key!r}) references "
                f"unregistered canonical_entity_type '{c_val}'."
            )
        norm_key = (v_key, e_key.lower())
        if norm_key in normalized and normalized[norm_key] != c_val:
            raise ValueError(
                f"Conflicting source_entity_mappings entries for ({v_key!r}, {e_key.lower()!r})."
            )
        normalized[norm_key] = c_val
    return normalized


def _collect_connector_keys(
    connector: ConnectorCatalogItemDto,
    *,
    owners: dict[str, str],
) -> tuple[str, tuple[str, ...], set[str]]:
    primary_key = connector.vendor.strip().lower()
    if not primary_key:
        raise ValueError("ConnectorCatalogItemDto.vendor must be non-empty.")
    keys = (primary_key, *(alias.strip().lower() for alias in connector.vendor_aliases))
    seen_in_connector: set[str] = set()
    for key in keys:
        if not key:
            raise ValueError(f"Connector '{primary_key}' declared an empty vendor alias.")
        if key in seen_in_connector:
            raise ValueError(f"Connector '{primary_key}' declared duplicate vendor alias '{key}'.")
        seen_in_connector.add(key)
        if key in owners:
            raise ValueError(
                f"Conflicting connector discovery key '{key}' claimed by both "
                f"'{owners[key]}' and '{primary_key}'."
            )
        owners[key] = primary_key
    return primary_key, keys, seen_in_connector


def _resolve_connector_fallbacks(
    *,
    primary_key: str,
    keys: tuple[str, ...],
    fallback_entities: tuple[DiscoveredEntitySchema, ...],
    allowed_canonical_types: frozenset[str],
    normalized_mappings: Mapping[tuple[str, str], str],
) -> tuple[DiscoveredEntitySchema, ...]:
    overlay_entities: list[DiscoveredEntitySchema] = []
    for entity in fallback_entities:
        if not entity.name.strip():
            raise ValueError(
                f"Connector '{primary_key}' declared a fallback entity with an empty name."
            )
        if (
            allowed_canonical_types
            and entity.canonical_entity_type is not None
            and entity.canonical_entity_type.strip().upper() not in allowed_canonical_types
        ):
            raise ValueError(
                f"Connector '{primary_key}' fallback entity '{entity.name}' references "
                f"unregistered canonical_entity_type '{entity.canonical_entity_type}'."
            )
        mapped_type = (
            entity.canonical_entity_type.strip().upper()
            if entity.canonical_entity_type is not None
            else None
        )
        if mapped_type is None:
            for key in keys:
                candidate = normalized_mappings.get((key, entity.name.strip().lower()))
                if candidate is not None:
                    mapped_type = candidate
                    break
        if mapped_type != entity.canonical_entity_type:
            overlay_entities.append(replace(entity, canonical_entity_type=mapped_type))
        else:
            overlay_entities.append(entity)
    return tuple(overlay_entities)


def _collect_connector_mappings(
    *,
    primary_key: str,
    seen_in_connector: set[str],
    normalized_mappings: Mapping[tuple[str, str], str],
) -> dict[str, str]:
    connector_mappings: dict[str, str] = {}
    for (map_v, map_e), map_c in normalized_mappings.items():
        if map_v not in seen_in_connector:
            continue
        prev = connector_mappings.get(map_e)
        if prev is not None and prev != map_c:
            raise ValueError(
                f"Conflicting source_entity_mappings for connector '{primary_key}' "
                f"entity '{map_e}'."
            )
        connector_mappings[map_e] = map_c
    return connector_mappings


class ManifestDiscoveryCatalog:
    """Vertical-agnostic discovery catalog built automatically from connector manifests."""

    def __init__(
        self,
        connectors: Sequence[ConnectorCatalogItemDto],
        *,
        canonical_entity_types: AbstractSet[str] = frozenset(),
        source_entity_mappings: Mapping[tuple[str, str], str] | None = None,
    ) -> None:
        self._canonical_entity_types = _normalize_canonical_types(canonical_entity_types)
        normalized_mappings = _normalize_source_mappings(
            source_entity_mappings,
            allowed_canonical_types=self._canonical_entity_types,
        )
        fallbacks: dict[str, tuple[DiscoveredEntitySchema, ...]] = {}
        owners: dict[str, str] = {}
        expanded_mappings: dict[tuple[str, str], str] = dict(normalized_mappings)
        for connector in connectors:
            primary_key, keys, seen_in_connector = _collect_connector_keys(connector, owners=owners)
            resolved_tuple = _resolve_connector_fallbacks(
                primary_key=primary_key,
                keys=keys,
                fallback_entities=connector.fallback_entities,
                allowed_canonical_types=self._canonical_entity_types,
                normalized_mappings=normalized_mappings,
            )
            connector_mappings = _collect_connector_mappings(
                primary_key=primary_key,
                seen_in_connector=seen_in_connector,
                normalized_mappings=normalized_mappings,
            )
            for key in keys:
                fallbacks[key] = resolved_tuple
                for map_e, map_c in connector_mappings.items():
                    expanded_mappings.setdefault((key, map_e), map_c)

        self._fallbacks_by_vendor: Mapping[str, tuple[DiscoveredEntitySchema, ...]] = (
            MappingProxyType(fallbacks)
        )
        self._source_entity_mappings: Mapping[tuple[str, str], str] = MappingProxyType(
            expanded_mappings
        )

    def normalize_canonical_entity_type(self, raw_type: str) -> str | None:
        candidate = raw_type.strip().upper()
        return candidate if candidate in self._canonical_entity_types else None

    def fallback_entities_for_vendor(self, vendor: str) -> tuple[DiscoveredEntitySchema, ...]:
        return self._fallbacks_by_vendor.get(vendor.strip().lower(), ())

    def resolve_source_entity_mapping(self, vendor: str, source_entity_name: str) -> str | None:
        return self._source_entity_mappings.get(
            (vendor.strip().lower(), source_entity_name.strip().lower())
        )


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
