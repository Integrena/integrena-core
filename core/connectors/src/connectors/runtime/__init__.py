"""Worker-only runtime engines and OCP ConnectorClientRegistry exports.

NOTE: ``soap_dispatch`` and ``xml_parser`` are intentionally NOT re-exported here so
importing ``connectors.runtime`` never pulls ``lxml`` eagerly.
"""

from __future__ import annotations

from connectors.runtime.client_registry import ConnectorClientRegistry
from connectors.runtime.context import (
    ConnectorClientBuildContext,
    ConnectorClientFactory,
    to_delivery_failure,
    utc_now,
)
from connectors.runtime.declarative_client import DeclarativeHttpConnectorClient
from connectors.runtime.headers import (
    ensure_aware_utc,
    merge_outbound_headers,
    resolve_relative_endpoint,
    validate_endpoint_url_result,
)
from connectors.runtime.rest_client import RestProtocolConnectorClient
from connectors.runtime.rest_dispatch import (
    execute_claim_check_rest_batch,
    execute_idempotent_rest_post,
)
from connectors.runtime.stream_parser import (
    coerce_json_dict,
    iter_csv_records,
    iter_json_records,
    iter_ndjson_records,
    sniff_stream_format,
)

__all__ = [
    "ConnectorClientBuildContext",
    "ConnectorClientFactory",
    "ConnectorClientRegistry",
    "DeclarativeHttpConnectorClient",
    "RestProtocolConnectorClient",
    "coerce_json_dict",
    "ensure_aware_utc",
    "execute_claim_check_rest_batch",
    "execute_idempotent_rest_post",
    "iter_csv_records",
    "iter_json_records",
    "iter_ndjson_records",
    "merge_outbound_headers",
    "resolve_relative_endpoint",
    "sniff_stream_format",
    "to_delivery_failure",
    "utc_now",
    "validate_endpoint_url_result",
]
