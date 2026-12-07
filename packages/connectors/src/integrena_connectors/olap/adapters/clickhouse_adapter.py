"""ClickHouse HTTP analytical database adapter."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence

import httpx
import structlog

from integrena_canonical import JsonValue
from integrena_connectors.olap.domain.exceptions import OlapConnectionError, OlapQueryError
from integrena_connectors.olap.ports.olap_client_port import OlapClientPort

logger = structlog.get_logger(__name__)

_SAFE_SQL_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*$")


def _validate_sql_identifier(identifier: str) -> str:
    cleaned = identifier.strip()
    if not _SAFE_SQL_IDENTIFIER_RE.match(cleaned):
        raise ValueError(f"Unsafe SQL identifier: '{identifier}'")
    return cleaned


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
        self._client = client or httpx.AsyncClient(timeout=timeout_seconds)

    def _headers(self) -> dict[str, str]:
        headers: dict[str, str] = {"X-ClickHouse-Database": self._database}
        if self._user:
            headers["X-ClickHouse-User"] = self._user
        if self._password:
            headers["X-ClickHouse-Key"] = self._password
        return headers

    async def ping(self) -> bool:
        try:
            resp = await self._client.get(
                f"{self._endpoint_url}/ping",
                headers=self._headers(),
                timeout=5.0,
            )
            return resp.status_code == 200 and resp.text.strip() == "Ok."
        except (httpx.HTTPError, OSError) as exc:
            logger.warning("clickhouse_ping_failed", error=str(exc))
            return False

    async def execute_query(
        self,
        sql: str,
        params: Mapping[str, JsonValue] | None = None,
    ) -> list[dict[str, JsonValue]]:
        url_params: dict[str, str] = {
            "database": self._database,
            "default_format": "JSON",
        }
        if params:
            for k, v in params.items():
                url_params[f"param_{k}"] = json.dumps(v) if isinstance(v, (dict, list)) else str(v)

        try:
            response = await self._client.post(
                self._endpoint_url,
                params=url_params,
                headers=self._headers(),
                content=sql.encode("utf-8"),
            )
        except httpx.RequestError as exc:
            raise OlapConnectionError(f"ClickHouse connection failed: {exc}") from exc

        if response.status_code != 200:
            raise OlapQueryError(
                f"ClickHouse query error ({response.status_code}): {response.text}",
                query=sql,
            )

        try:
            data = response.json()
            raw_rows = data.get("data", [])
            return [row for row in raw_rows if isinstance(row, dict)]
        except (ValueError, KeyError, TypeError) as exc:
            raise OlapQueryError(
                f"Failed to parse ClickHouse JSON response: {exc}", query=sql
            ) from exc

    async def insert_batch(
        self,
        table: str,
        records: Sequence[Mapping[str, JsonValue]],
    ) -> int:
        if not records:
            return 0

        safe_table = _validate_sql_identifier(table)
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
        except httpx.RequestError as exc:
            raise OlapConnectionError(f"ClickHouse batch insert connection failed: {exc}") from exc

        if response.status_code != 200:
            raise OlapQueryError(
                f"ClickHouse batch insert failed ({response.status_code}): {response.text}",
                query=f"INSERT INTO {safe_table}",
            )

        return len(records)

    async def insert_arrow_stream(
        self,
        table: str,
        arrow_ipc_bytes: bytes,
        *,
        dedup_token: str | None = None,
    ) -> None:
        """Stream zero-copy Apache Arrow IPC batches into ClickHouse via FORMAT ArrowStream."""
        safe_table = _validate_sql_identifier(table)
        if not arrow_ipc_bytes:
            return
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
        except httpx.RequestError as exc:
            raise OlapConnectionError(
                f"ClickHouse ArrowStream insert connection failed: {exc}"
            ) from exc

        if response.status_code != 200:
            raise OlapQueryError(
                f"ClickHouse ArrowStream insert failed ({response.status_code}): {response.text}",
                query=f"INSERT INTO {safe_table} FORMAT ArrowStream",
            )

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()
