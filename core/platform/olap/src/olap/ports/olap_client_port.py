"""Port protocol and typed frozen error hierarchy for analytical OLAP databases."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from seedwork import (
    AuthenticationError,
    AuthorizationError,
    DomainError,
    JsonValue,
    RateLimitedError,
    Result,
    TransientError,
    UpstreamFailureError,
    ValidationError,
)


class OlapErrorCode(StrEnum):
    """Typed machine error codes returned by OLAP client ports."""

    CONNECTION_ERROR = "OLAP_CONNECTION_ERROR"
    AUTH_FAILED = "OLAP_AUTH_FAILED"
    AUTHORIZATION_FAILED = "OLAP_AUTHORIZATION_FAILED"
    RATE_LIMITED = "OLAP_RATE_LIMITED"
    QUERY_ERROR = "OLAP_QUERY_ERROR"
    INVALID_RESPONSE = "OLAP_INVALID_RESPONSE"
    INVALID_IDENTIFIER = "OLAP_INVALID_IDENTIFIER"


@dataclass(frozen=True, kw_only=True)
class OlapConnectionError(TransientError):
    """Retryable transport/connectivity failure reaching the OLAP cluster."""

    code: str = OlapErrorCode.CONNECTION_ERROR


@dataclass(frozen=True, kw_only=True)
class OlapAuthError(AuthenticationError):
    """Non-retryable OLAP authentication failure (HTTP 401)."""

    code: str = OlapErrorCode.AUTH_FAILED


@dataclass(frozen=True, kw_only=True)
class OlapAuthorizationError(AuthorizationError):
    """Non-retryable OLAP permission failure (HTTP 403)."""

    code: str = OlapErrorCode.AUTHORIZATION_FAILED


@dataclass(frozen=True, kw_only=True)
class OlapRateLimitedError(RateLimitedError):
    """Retryable OLAP backpressure/throttling failure (HTTP 429)."""

    code: str = OlapErrorCode.RATE_LIMITED


@dataclass(frozen=True, kw_only=True)
class OlapTransientQueryError(TransientError):
    """Retryable OLAP server/cluster query failure (HTTP 408 / 5xx)."""

    code: str = OlapErrorCode.QUERY_ERROR


@dataclass(frozen=True, kw_only=True)
class OlapQueryError(UpstreamFailureError):
    """Non-retryable OLAP query/statement failure (HTTP 4xx)."""

    code: str = OlapErrorCode.QUERY_ERROR


@dataclass(frozen=True, kw_only=True)
class OlapInvalidResponseError(UpstreamFailureError):
    """Non-retryable malformed or unexpected OLAP JSON response payload."""

    code: str = OlapErrorCode.INVALID_RESPONSE


@dataclass(frozen=True, kw_only=True)
class OlapInvalidIdentifierError(ValidationError):
    """Non-retryable SQL identifier validation failure."""

    code: str = OlapErrorCode.INVALID_IDENTIFIER


class OlapClientPort(Protocol):
    """Abstract outbound port for high-speed analytical queries and batch inserts."""

    async def execute_query(
        self,
        sql: str,
        params: Mapping[str, JsonValue] | None = None,
    ) -> Result[list[dict[str, JsonValue]], DomainError]: ...

    async def insert_batch(
        self,
        table: str,
        records: Sequence[Mapping[str, JsonValue]],
    ) -> Result[int, DomainError]: ...

    async def insert_arrow_stream(
        self,
        table: str,
        arrow_ipc_bytes: bytes,
        *,
        dedup_token: str | None = None,
    ) -> Result[None, DomainError]: ...

    async def ping(self) -> bool: ...

    async def close(self) -> None: ...
