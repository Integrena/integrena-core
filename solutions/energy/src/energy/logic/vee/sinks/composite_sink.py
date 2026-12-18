"""Composite Silver sink with safe Parquet-only compensating cleanup on secondary failure."""

from __future__ import annotations

import pyarrow as pa
import structlog

from energy.logic.vee.ports.sinks import SilverReadingsSinkPort
from energy.logic.vee.ports.storage import (
    BatchIngestContext,
    SilverCommitReceipt,
)
from seedwork import DomainError, Result
from storage.ports import ObjectStoragePort

logger = structlog.get_logger(__name__)

_DELETABLE_OBJECT_SINK_NAME = "parquet"


class CompositeSilverSink:
    """Dual-write (or N-way) Silver sink fanning out a single Silver batch to swappable sinks.

    If a downstream sink fails after one or more object-backed Parquet writes succeeded and
    ``cleanup_storage`` is provided, deletes ONLY the uncommitted Parquet objects from prior
    receipts (never Iceberg table directories or ClickHouse URIs).
    """

    def __init__(
        self,
        primary: SilverReadingsSinkPort,
        *secondaries: SilverReadingsSinkPort,
        cleanup_storage: ObjectStoragePort | None = None,
    ) -> None:
        self._primary = primary
        self._all_sinks: tuple[SilverReadingsSinkPort, ...] = (primary, *secondaries)
        self._cleanup_storage = cleanup_storage

    @property
    def sink_name(self) -> str:
        joined = "+".join(sink.sink_name for sink in self._all_sinks)
        return f"composite({joined})"

    async def write_silver(
        self,
        table: pa.Table,
        context: BatchIngestContext,
    ) -> Result[SilverCommitReceipt, DomainError]:
        receipts: list[SilverCommitReceipt] = []
        for sink in self._all_sinks:
            res = await sink.write_silver(table, context)
            if res.is_err:
                logger.error(
                    "composite_silver_sink_member_failed",
                    batch_id=context.batch_id,
                    failed_sink=sink.sink_name,
                    completed_sinks=[r.sink_name for r in receipts],
                    error_code=res.unwrap_err().code,
                )
                if self._cleanup_storage is not None:
                    for completed in receipts:
                        if (
                            completed.sink_name == _DELETABLE_OBJECT_SINK_NAME
                            and completed.silver_uri
                        ):
                            cleanup_res = await self._cleanup_storage.delete(completed.silver_uri)
                            if cleanup_res.is_err:
                                logger.error(
                                    "composite_silver_cleanup_failed",
                                    batch_id=context.batch_id,
                                    orphan_uri=completed.silver_uri,
                                    error=cleanup_res.unwrap_err().message,
                                )
                return res
            receipts.append(res.unwrap())

        combined_snapshot = "|".join(f"{r.sink_name}={r.snapshot_ref}" for r in receipts)
        primary_uri = receipts[0].silver_uri
        return Result.ok(
            SilverCommitReceipt(
                batch_id=context.batch_id,
                sink_name=self.sink_name,
                committed_rows=table.num_rows,
                snapshot_ref=combined_snapshot,
                silver_uri=primary_uri,
            )
        )

    async def write_quarantine(
        self,
        table: pa.Table,
        context: BatchIngestContext,
    ) -> Result[str | None, DomainError]:
        return await self._primary.write_quarantine(table, context)
