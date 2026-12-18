"""Public API-safe exports for ``connectors.contracts``."""

from __future__ import annotations

from connectors.contracts.declarative import (
    BLOCKED_DECLARATIVE_HEADERS,
    MAX_DECLARATIVE_PAGE_SIZE,
    ConnectorProperty,
    ConnectorPropertySchema,
    DeclarativeHttpSpec,
    DropdownOption,
    HttpActionSpec,
    HttpMethod,
    PaginationConfig,
    PaginationType,
    PropertyType,
)
from connectors.contracts.manifest import ConnectorManifest, DiscoveryStrategy
from connectors.contracts.ports import (
    ConnectorClientPort,
    ConnectorClientRegistryPort,
    ConnectorManifestRegistryPort,
    WirePayloadParserPort,
)
from connectors.contracts.wire import (
    WireBatchDispatchRequest,
    WireEntityPage,
    WireOperationReceipt,
    WireOperationRequest,
    WireParsedRecord,
)

__all__ = [
    "BLOCKED_DECLARATIVE_HEADERS",
    "MAX_DECLARATIVE_PAGE_SIZE",
    "ConnectorClientPort",
    "ConnectorClientRegistryPort",
    "ConnectorManifest",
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
]
