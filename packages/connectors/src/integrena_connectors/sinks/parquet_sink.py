"""Async cloud-agnostic Parquet Silver & Quarantine sink backed by ObjectStoragePort."""

from __future__ import annotations

import asyncio
import hashlib
from datetime import UTC, datetime

import pyarrow as pa
import structlog

from integrena_ami.ports.storage import (
    BatchIngestContext,
    ObjectStoragePort,
    SilverCommitReceipt,
    StorageLayer,
)
from integrena_ami.schemas.arrow_schemas import ParquetCompression, table_to_parquet_bytes
from integrena_canonical import DomainError, HesVendor, Result

logger = structlog.get_logger(__name__)


def _resolve_vendor_stream_name(context: BatchIngestContext) -> str:
    return (
        context.hes_vendor.value
        if isinstance(context.hes_vendor, HesVendor)
        else str(context.hes_vendor)
    )


def _resolve_partition_date(context: BatchIngestContext) -> datetime:
    return (
        context.partition_date_utc if context.partition_date_utc is not None else datetime.now(UTC)
    )


class ParquetSilverSink:
    """Writes Silver and Quarantine PyArrow tables as zstd Parquet asynchronously without blocking."""

    def __init__(
        self,
        storage: ObjectStoragePort,
        *,
        compression: ParquetCompression = "zstd",
    ) -> None:
        self._storage = storage
        self._compression: ParquetCompression = compression

    @property
    def sink_name(self) -> str:
        return "parquet"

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
                    snapshot_ref="parquet_noop:empty",
                    silver_uri=None,
                )
            )

        key_res = self._storage.build_partitioned_key(
            layer=StorageLayer.SILVER,
            stream_name=_resolve_vendor_stream_name(context),
            batch_id=context.batch_id,
            extension="parquet",
            partition_date_utc=_resolve_partition_date(context),
        )
        if key_res.is_err:
            return Result.fail(key_res.unwrap_err())
        key = key_res.unwrap()

        try:
            parquet_bytes = await asyncio.to_thread(
                table_to_parquet_bytes,
                table,
                compression=self._compression,
            )
        except (pa.ArrowException, OSError, ValueError) as exc:
            logger.exception(
                "parquet_silver_encode_failed",
                batch_id=context.batch_id,
                key=key,
            )
            return Result.fail(
                DomainError(
                    code="SILVER_SINK_WRITE_FAILED",
                    message=f"Failed to serialize Silver Parquet for batch '{context.batch_id}': {exc}",
                    remediation_hint="Verify Silver table schema conforms to SILVER_READINGS_SCHEMA.",
                )
            )

        digest = hashlib.sha256(parquet_bytes).hexdigest()[:16]
        put_res = await self._storage.put_bytes(
            key,
            parquet_bytes,
            content_type="application/vnd.apache.parquet",
        )
        if put_res.is_err:
            err = put_res.unwrap_err()
            logger.error(
                "parquet_silver_write_failed",
                batch_id=context.batch_id,
                key=key,
                error_code=err.code,
                error=err.message,
            )
            return Result.fail(
                DomainError(
                    code="SILVER_SINK_WRITE_FAILED",
                    message=f"Failed to write Silver Parquet for batch '{context.batch_id}': {err.message}",
                    remediation_hint=err.remediation_hint,
                )
            )

        silver_uri = put_res.unwrap()
        logger.info(
            "parquet_silver_committed",
            batch_id=context.batch_id,
            silver_uri=silver_uri,
            committed_rows=table.num_rows,
            bytes=len(parquet_bytes),
        )
        return Result.ok(
            SilverCommitReceipt(
                batch_id=context.batch_id,
                sink_name=self.sink_name,
                committed_rows=table.num_rows,
                snapshot_ref=f"parquet_sha256:{digest}",
                silver_uri=silver_uri,
            )
        )

    async def write_quarantine(
        self,
        table: pa.Table,
        context: BatchIngestContext,
    ) -> Result[str | None, DomainError]:
        if table.num_rows == 0:
            return Result.ok(None)

        key_res = self._storage.build_partitioned_key(
            layer=StorageLayer.QUARANTINE,
            stream_name=_resolve_vendor_stream_name(context),
            batch_id=context.batch_id,
            extension="parquet",
            partition_date_utc=_resolve_partition_date(context),
        )
        if key_res.is_err:
            return Result.fail(key_res.unwrap_err())
        key = key_res.unwrap()

        try:
            parquet_bytes = await asyncio.to_thread(
                table_to_parquet_bytes,
                table,
                compression=self._compression,
            )
        except (pa.ArrowException, OSError, ValueError) as exc:
            logger.exception(
                "parquet_quarantine_encode_failed",
                batch_id=context.batch_id,
                key=key,
            )
            return Result.fail(
                DomainError(
                    code="QUARANTINE_WRITE_FAILED",
                    message=(
                        f"Failed to serialize Quarantine Parquet for batch '{context.batch_id}': {exc}"
                    ),
                    remediation_hint="Verify Quarantine table conforms to QUARANTINE_READINGS_SCHEMA.",
                )
            )

        put_res = await self._storage.put_bytes(
            key,
            parquet_bytes,
            content_type="application/vnd.apache.parquet",
        )
        if put_res.is_err:
            err = put_res.unwrap_err()
            logger.error(
                "parquet_quarantine_write_failed",
                batch_id=context.batch_id,
                key=key,
                error_code=err.code,
                error=err.message,
            )
            return Result.fail(
                DomainError(
                    code="QUARANTINE_WRITE_FAILED",
                    message=(
                        f"Failed to write Quarantine Parquet for batch '{context.batch_id}': "
                        f"{err.message}"
                    ),
                    remediation_hint=err.remediation_hint,
                )
            )

        quarantine_uri = put_res.unwrap()
        logger.info(
            "parquet_quarantine_committed",
            batch_id=context.batch_id,
            quarantine_uri=quarantine_uri,
            quarantined_rows=table.num_rows,
        )
        return Result.ok(quarantine_uri)
