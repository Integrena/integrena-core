"""ClickHouse HTTP analytical database adapter."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping, Sequence

import httpx
import structlog

from http_client import (
    DEFAULT_RATE_LIMIT_FALLBACK_SECONDS,
    HttpFailureClassification,
    OutboundFailureCategory,
    classify_http_status,
)
from olap.ports.olap_client_port import (
    OlapAuthError,
    OlapAuthorizationError,
    OlapClientPort,
    OlapConnectionError,
    OlapInvalidIdentifierError,
    OlapInvalidResponseError,
    OlapQueryError,
    OlapRateLimitedError,
    OlapTransientQueryError,
)
from security import sanitize_url_for_logging, scrub_string_value
from seedwork import DomainError, JsonValue, Result

logger = structlog.get_logger(__name__)

_SAFE_SQL_IDENTIFIER_RE = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?\Z")
_SAFE_PARAM_KEY_RE = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*\Z")
_MAX_ERROR_BODY_PREVIEW_CHARS = 500

_OlapHttpErrorBuilder = Callable[[HttpFailureClassification, str], DomainError]


def _build_olap_auth_error(classification: HttpFailureClassification, message: str) -> DomainError:
    return OlapAuthError(
        message=message,
        remediation_hint=classification.remediation_hint,
    )


def _build_olap_forbidden_error(
    classification: HttpFailureClassification, message: str
) -> DomainError:
    return OlapAuthorizationError(
        message=message,
        remediation_hint=classification.remediation_hint,
    )


def _build_olap_rate_limited_error(
    classification: HttpFailureClassification, message: str
) -> DomainError:
    delay = (
        classification.retry_after_seconds
        if classification.retry_after_seconds is not None
        else DEFAULT_RATE_LIMIT_FALLBACK_SECONDS
    )
    return OlapRateLimitedError(
        message=message,
        remediation_hint=classification.remediation_hint,
        retry_after_seconds=delay,
    )


def _build_olap_transient_error(
    classification: HttpFailureClassification, message: str
) -> DomainError:
    return OlapTransientQueryError(
        message=message,
        remediation_hint=classification.remediation_hint,
        retry_after_seconds=classification.retry_after_seconds,
    )


def _build_olap_query_error(classification: HttpFailureClassification, message: str) -> DomainError:
    return OlapQueryError(
        message=message,
        remediation_hint=classification.remediation_hint,
    )


_CATEGORY_TO_OLAP_BUILDER: Mapping[OutboundFailureCategory, _OlapHttpErrorBuilder] = {
    OutboundFailureCategory.AUTH_EXPIRED: _build_olap_auth_error,
    OutboundFailureCategory.AUTH_FORBIDDEN: _build_olap_forbidden_error,
    OutboundFailureCategory.RATE_LIMITED: _build_olap_rate_limited_error,
    OutboundFailureCategory.TRANSIENT: _build_olap_transient_error,
    OutboundFailureCategory.VALIDATION_ERROR: _build_olap_query_error,
    OutboundFailureCategory.CONFLICT: _build_olap_query_error,
    OutboundFailureCategory.TERMINAL: _build_olap_query_error,
}


def _validate_sql_identifier(identifier: str) -> Result[str, DomainError]:
    cleaned = identifier.strip()
    if not _SAFE_SQL_IDENTIFIER_RE.match(cleaned):
        scrubbed = scrub_string_value(identifier)
        logger.error("clickhouse_invalid_sql_identifier", identifier=scrubbed)
        return Result.fail(
            OlapInvalidIdentifierError(
                message=f"Unsafe SQL identifier: '{scrubbed}'",
                remediation_hint="Use alphanumeric, underscore, or dot-qualified table names only.",
            )
        )
    return Result.ok(cleaned)


class ClickHouseHttpAdapter(OlapClientPort):
    """High-throughput ClickHouse OLAP adapter communicating over standard HTTP."""

    def __init__(
        self,
        endpoint_url: str = "http://localhost:8123",
        database: str = "integrena",
        user: str = "default",
        password: str = "",
        timeout_seconds: float = 30.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._endpoint_url = endpoint_url.rstrip("/")
        self._database = database
        self._user = user
        self._password = password
        self._timeout_seconds = timeout_seconds
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            timeout=timeout_seconds,
            trust_env=False,
            follow_redirects=False,
        )

    def _headers(self) -> dict[str, str]:
        headers: dict[str, str] = {"X-ClickHouse-Database": self._database}
        if self._user:
            headers["X-ClickHouse-User"] = self._user
        if self._password:
            headers["X-ClickHouse-Key"] = self._password
        return headers

    def _connection_error(self, *, operation: str, exc: httpx.HTTPError | OSError) -> DomainError:
        scrubbed_error = scrub_string_value(str(exc))
        logger.error(
            "clickhouse_connection_failed",
            operation=operation,
            endpoint=sanitize_url_for_logging(self._endpoint_url),
            error=scrubbed_error,
        )
        return OlapConnectionError(
            message=f"ClickHouse {operation} connection failed: {scrubbed_error}",
            remediation_hint=(
                "Verify ClickHouse endpoint reachability, network policy, and cluster health."
            ),
        )

    def _http_error(
        self,
        *,
        operation: str,
        classification: HttpFailureClassification,
        response: httpx.Response,
    ) -> DomainError:
        if (
            classification.is_idempotent_success
            or classification.category is OutboundFailureCategory.CONFLICT_IDEMPOTENT
        ):
            raise ValueError(
                "Cannot convert an idempotent-success HTTP classification into an OLAP DomainError."
            )
        body_preview = scrub_string_value(response.text[:65_536])[:_MAX_ERROR_BODY_PREVIEW_CHARS]
        message = f"ClickHouse {operation} failed ({classification.status_code}): {body_preview}"
        builder = _CATEGORY_TO_OLAP_BUILDER[classification.category]
        err = builder(classification, message)
        logger.error(
            "clickhouse_http_error",
            operation=operation,
            endpoint=sanitize_url_for_logging(self._endpoint_url),
            status_code=classification.status_code,
            error_code=err.code,
            retryable=err.retryable,
        )
        return err

    def _invalid_response_error(self, detail: str) -> DomainError:
        scrubbed_detail = scrub_string_value(detail)
        logger.error(
            "clickhouse_invalid_response",
            endpoint=sanitize_url_for_logging(self._endpoint_url),
            error=scrubbed_detail,
        )
        return OlapInvalidResponseError(
            message=f"Failed to parse ClickHouse JSON response: {scrubbed_detail}",
            remediation_hint="Verify default_format=JSON and ClickHouse HTTP response body.",
        )

    async def ping(self) -> bool:
        try:
            resp = await self._client.get(
                f"{self._endpoint_url}/ping",
                headers=self._headers(),
                timeout=5.0,
            )
            return resp.status_code == 200 and resp.text.strip() == "Ok."
        except (httpx.HTTPError, OSError) as exc:
            logger.error(
                "clickhouse_ping_failed",
                endpoint=sanitize_url_for_logging(self._endpoint_url),
                error=scrub_string_value(str(exc)),
            )
            return False

    async def execute_query(
        self,
        sql: str,
        params: Mapping[str, JsonValue] | None = None,
    ) -> Result[list[dict[str, JsonValue]], DomainError]:
        url_params: dict[str, str] = {
            "database": self._database,
            "default_format": "JSON",
        }
        if params:
            for k, v in params.items():
                if not _SAFE_PARAM_KEY_RE.match(k):
                    scrubbed_key = scrub_string_value(k)
                    logger.error("clickhouse_invalid_query_param_key", param_key=scrubbed_key)
                    return Result.fail(
                        OlapInvalidIdentifierError(
                            message=f"Unsafe query parameter name: '{scrubbed_key}'",
                            remediation_hint="Use alphanumeric and underscore query parameter names only.",
                        )
                    )
                if isinstance(v, bool):
                    serialized = "true" if v else "false"
                elif isinstance(v, (dict, list)):
                    serialized = json.dumps(v)
                else:
                    serialized = str(v)
                url_params[f"param_{k}"] = serialized

        try:
            response = await self._client.post(
                self._endpoint_url,
                params=url_params,
                headers=self._headers(),
                content=sql.encode("utf-8"),
            )
        except (httpx.HTTPError, OSError) as exc:
            return Result.fail(self._connection_error(operation="query", exc=exc))

        classification = classify_http_status(response.status_code, headers=response.headers)
        if classification is not None:
            return Result.fail(
                self._http_error(
                    operation="query",
                    classification=classification,
                    response=response,
                )
            )

        try:
            data = response.json()
        except ValueError as exc:
            return Result.fail(self._invalid_response_error(str(exc)))

        if not isinstance(data, dict):
            return Result.fail(
                self._invalid_response_error("ClickHouse JSON response root must be an object.")
            )
        raw_rows = data.get("data", [])
        if not isinstance(raw_rows, list):
            return Result.fail(
                self._invalid_response_error(
                    "ClickHouse JSON response 'data' field must be a list."
                )
            )
        rows: list[dict[str, JsonValue]] = []
        for row in raw_rows:
            if not isinstance(row, dict):
                return Result.fail(
                    self._invalid_response_error(
                        "ClickHouse JSON response 'data' elements must be objects."
                    )
                )
            rows.append(row)
        return Result.ok(rows)

    async def insert_batch(
        self,
        table: str,
        records: Sequence[Mapping[str, JsonValue]],
    ) -> Result[int, DomainError]:
        table_result = _validate_sql_identifier(table)
        if table_result.is_err:
            return Result.fail(table_result.unwrap_err())
        if not records:
            return Result.ok(0)

        safe_table = table_result.unwrap()
        body = "\n".join(json.dumps(dict(rec)) for rec in records).encode("utf-8")
        url_params = {
            "database": self._database,
            "query": f"INSERT INTO {safe_table} FORMAT JSONEachRow",
        }

        try:
            response = await self._client.post(
                self._endpoint_url,
                params=url_params,
                headers=self._headers(),
                content=body,
            )
        except (httpx.HTTPError, OSError) as exc:
            return Result.fail(self._connection_error(operation="batch insert", exc=exc))

        classification = classify_http_status(response.status_code, headers=response.headers)
        if classification is not None:
            return Result.fail(
                self._http_error(
                    operation="batch insert",
                    classification=classification,
                    response=response,
                )
            )

        return Result.ok(len(records))

    async def insert_arrow_stream(
        self,
        table: str,
        arrow_ipc_bytes: bytes,
        *,
        dedup_token: str | None = None,
    ) -> Result[None, DomainError]:
        """Stream zero-copy Apache Arrow IPC batches into ClickHouse via FORMAT ArrowStream."""
        table_result = _validate_sql_identifier(table)
        if table_result.is_err:
            return Result.fail(table_result.unwrap_err())
        if not arrow_ipc_bytes:
            return Result.ok(None)

        safe_table = table_result.unwrap()
        headers = {**self._headers(), "Content-Type": "application/octet-stream"}
        url_params: dict[str, str] = {
            "database": self._database,
            "query": f"INSERT INTO {safe_table} FORMAT ArrowStream",
        }
        if dedup_token:
            url_params["insert_deduplication_token"] = dedup_token
        try:
            response = await self._client.post(
                self._endpoint_url,
                params=url_params,
                headers=headers,
                content=arrow_ipc_bytes,
            )
        except (httpx.HTTPError, OSError) as exc:
            return Result.fail(self._connection_error(operation="ArrowStream insert", exc=exc))

        classification = classify_http_status(response.status_code, headers=response.headers)
        if classification is not None:
            return Result.fail(
                self._http_error(
                    operation="ArrowStream insert",
                    classification=classification,
                    response=response,
                )
            )

        return Result.ok(None)

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()
