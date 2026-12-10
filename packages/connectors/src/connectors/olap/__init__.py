"""OLAP ClickHouse adapter and typed frozen error exports."""

from connectors.olap.adapters.clickhouse_adapter import ClickHouseHttpAdapter
from connectors.olap.ports.olap_client_port import (
    OlapAuthError,
    OlapAuthorizationError,
    OlapClientPort,
    OlapConnectionError,
    OlapErrorCode,
    OlapInvalidIdentifierError,
    OlapInvalidResponseError,
    OlapQueryError,
    OlapRateLimitedError,
    OlapTransientQueryError,
)

__all__ = [
    "ClickHouseHttpAdapter",
    "OlapAuthError",
    "OlapAuthorizationError",
    "OlapClientPort",
    "OlapConnectionError",
    "OlapErrorCode",
    "OlapInvalidIdentifierError",
    "OlapInvalidResponseError",
    "OlapQueryError",
    "OlapRateLimitedError",
    "OlapTransientQueryError",
]
