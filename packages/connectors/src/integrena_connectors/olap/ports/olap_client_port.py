"""Port protocol for analytical OLAP databases (ClickHouse / DuckDB)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Protocol

from integrena_canonical import JsonValue


class OlapClientPort(Protocol):
    """Abstract outbound port for high-speed analytical queries and batch inserts."""

    async def execute_query(
        self,
        sql: str,
        params: Mapping[str, JsonValue] | None = None,
    ) -> list[dict[str, JsonValue]]: ...

    async def insert_batch(
        self,
        table: str,
        records: Sequence[Mapping[str, JsonValue]],
    ) -> int: ...

    async def insert_arrow_stream(
        self,
        table: str,
        arrow_ipc_bytes: bytes,
        *,
        dedup_token: str | None = None,
    ) -> None: ...

    async def ping(self) -> bool: ...

    async def close(self) -> None: ...
