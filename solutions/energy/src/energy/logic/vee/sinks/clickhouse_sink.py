"""ClickHouse ArrowStream Silver sink with chunked IPC streaming and injected QuarantineSinkPort."""

from __future__ import annotations

import asyncio
import hashlib
import re

import pyarrow as pa
import structlog

from energy.logic.vee.ports.sinks import (
    ArrowStreamTransportPort,
    QuarantineSinkPort,
)
from energy.logic.vee.ports.storage import (
    BatchIngestContext,
    SilverCommitReceipt,
)
from energy.logic.vee.schemas.arrow_schemas import table_to_arrow_ipc_stream
from seedwork import DomainError, InternalError, Result, UpstreamFailureError

logger = structlog.get_logger(__name__)

DEFAULT_IPC_CHUNK_ROWS = 100_000
_SAFE_TABLE_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.]*$")


class ClickHouseSilverSink:
    """Streams chunked Silver PyArrow Tables into an analytical store via ArrowStream IPC."""

    def __init__(
        self,
        transport: ArrowStreamTransportPort,
        *,
        table_name: str = "ami_silver_meter_readings",
        quarantine_sink: QuarantineSinkPort | None = None,
        chunk_rows: int = DEFAULT_IPC_CHUNK_ROWS,
    ) -> None:
        if not _SAFE_TABLE_NAME_RE.match(table_name):
            raise ValueError(
                f"Invalid ClickHouse table_name '{table_name}': must match ^[A-Za-z_][A-Za-z0-9_.]*$"
            )
        if chunk_rows <= 0:
            raise ValueError("chunk_rows must be positive")
        self._transport = transport
        self._table_name = table_name
        self._chunk_rows = chunk_rows
        self._quarantine_sink = quarantine_sink

    @property
    def sink_name(self) -> str:
        return "clickhouse_arrow_stream"

    async def write_silver(
        self,
        table: pa.Table,
        context: BatchIngestContext,
    ) -> Result[SilverCommitReceipt, DomainError]:
        if table.num_rows == 0:
            return Result.ok(
                SilverCommitReceipt(
                    batch_id=context.batch_id,
                    sink_name=self.sink_name,
                    committed_rows=0,
                    snapshot_ref="clickhouse_noop:empty",
                    silver_uri=None,
                )
            )

        hasher = hashlib.sha256()
        total_bytes = 0
        for offset in range(0, table.num_rows, self._chunk_rows):
            chunk = table.slice(offset, self._chunk_rows)
            try:
                arrow_ipc_bytes = await asyncio.to_thread(table_to_arrow_ipc_stream, chunk)
            except (pa.ArrowException, OSError, ValueError) as exc:
                logger.exception(
                    "clickhouse_silver_arrow_encode_failed",
                    batch_id=context.batch_id,
                    table=self._table_name,
                    rows=table.num_rows,
                )
                return Result.fail(
                    UpstreamFailureError(
                        code="CLICKHOUSE_SILVER_WRITE_FAILED",
                        message=(
                            f"Failed to encode {table.num_rows} rows for ClickHouse table "
                            f"'{self._table_name}': {exc}"
                        ),
                        remediation_hint="Verify Silver table schema conforms to SILVER_READINGS_SCHEMA.",
                    )
                )
            hasher.update(arrow_ipc_bytes)
            total_bytes += len(arrow_ipc_bytes)
            stream_res = await self._transport.insert_arrow_stream(
                self._table_name,
                arrow_ipc_bytes,
                dedup_token=f"{context.batch_id}:{offset}",
            )
            if stream_res.is_err:
                err = stream_res.unwrap_err()
                logger.error(
                    "clickhouse_silver_arrow_stream_failed",
                    batch_id=context.batch_id,
                    table=self._table_name,
                    rows=table.num_rows,
                    error_code=err.code,
                    error=err.message,
                )
                return Result.fail(err)

        digest = hasher.hexdigest()[:16]
        logger.info(
            "clickhouse_silver_committed",
            batch_id=context.batch_id,
            table=self._table_name,
            committed_rows=table.num_rows,
            arrow_bytes=total_bytes,
        )
        return Result.ok(
            SilverCommitReceipt(
                batch_id=context.batch_id,
                sink_name=self.sink_name,
                committed_rows=table.num_rows,
                snapshot_ref=f"clickhouse_ipc:{digest}",
                silver_uri=f"clickhouse://{self._table_name}",
            )
        )

    async def write_quarantine(
        self,
        table: pa.Table,
        context: BatchIngestContext,
    ) -> Result[str | None, DomainError]:
        if table.num_rows == 0:
            return Result.ok(None)
        if self._quarantine_sink is None:
            logger.error(
                "clickhouse_quarantine_sink_unconfigured",
                batch_id=context.batch_id,
                quarantined_rows=table.num_rows,
            )
            return Result.fail(
                InternalError(
                    code="QUARANTINE_STORAGE_UNCONFIGURED",
                    message=(
                        f"Refusing to discard {table.num_rows} quarantined rows for batch "
                        f"'{context.batch_id}': ClickHouseSilverSink has no quarantine_sink."
                    ),
                    remediation_hint=(
                        "Inject a QuarantineSinkPort into ClickHouseSilverSink or wrap it inside "
                        "CompositeSilverSink with an object-backed primary sink."
                    ),
                )
            )
        return await self._quarantine_sink.write_quarantine(table, context)
