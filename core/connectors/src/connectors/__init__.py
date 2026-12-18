"""API-safe root exports for ``core/connectors`` (contracts + manifest registry only).

Worker runtime engines (``connectors.runtime``), protocol clients, and streaming parsers
are NEVER imported from this package root so API containers remain isolated from worker SDKs.
"""

from __future__ import annotations

from connectors.contracts import (
    BLOCKED_DECLARATIVE_HEADERS,
    MAX_DECLARATIVE_PAGE_SIZE,
    ConnectorClientPort,
    ConnectorClientRegistryPort,
    ConnectorManifest,
    ConnectorManifestRegistryPort,
    ConnectorProperty,
    ConnectorPropertySchema,
    DeclarativeHttpSpec,
    DiscoveryStrategy,
    DropdownOption,
    HttpActionSpec,
    HttpMethod,
    PaginationConfig,
    PaginationType,
    PropertyType,
    WireBatchDispatchRequest,
    WireEntityPage,
    WireOperationReceipt,
    WireOperationRequest,
    WireParsedRecord,
    WirePayloadParserPort,
)
from connectors.registry import (
    BUILTIN_CONNECTOR_MANIFESTS,
    ConnectorManifestRegistry,
    build_builtin_manifest_registry,
)

__all__ = [
    "BLOCKED_DECLARATIVE_HEADERS",
    "BUILTIN_CONNECTOR_MANIFESTS",
    "MAX_DECLARATIVE_PAGE_SIZE",
    "ConnectorClientPort",
    "ConnectorClientRegistryPort",
    "ConnectorManifest",
    "ConnectorManifestRegistry",
    "ConnectorManifestRegistryPort",
    "ConnectorProperty",
    "ConnectorPropertySchema",
    "DeclarativeHttpSpec",
    "DiscoveryStrategy",
    "DropdownOption",
    "HttpActionSpec",
    "HttpMethod",
    "PaginationConfig",
    "PaginationType",
    "PropertyType",
    "WireBatchDispatchRequest",
    "WireEntityPage",
    "WireOperationReceipt",
    "WireOperationRequest",
    "WireParsedRecord",
    "WirePayloadParserPort",
    "build_builtin_manifest_registry",
]
