"""Streaming Bronze -> BinaryIO Parse -> Vectorized Polars Pre-VEE -> Zero-Loss Silver pipeline."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import tempfile
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import BinaryIO

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import structlog

from energy.entities.models import (
    BatchManifest,
    BatchManifestRepositoryPort,
    BatchStatus,
    HesVendor,
    MeterAssetVeeSnapshot,
)
from energy.logic.vee.engine_rules.engine import PolarsPreVeeEngine
from energy.logic.vee.engine_rules.policy import (
    OutageClusteringPolicy,
    PreVeeResult,
    VeePolicy,
)
from energy.logic.vee.ports.parsers import (
    StreamPayloadLimitExceededError,
    VendorParserRegistryPort,
)
from energy.logic.vee.ports.sinks import (
    MeterAssetSnapshotPort,
    SilverReadingsSinkPort,
)
from energy.logic.vee.ports.storage import (
    BatchIngestContext,
    SilverCommitReceipt,
)
from energy.logic.vee.schemas.arrow_schemas import (
    MAX_UNCOMPRESSED_TABLE_BYTES,
    RAW_PARSED_SCHEMA,
    empty_table,
    meter_assets_to_arrow_table,
)
from seedwork import (
    ConflictError,
    DomainError,
    InternalError,
    NotFoundError,
    PayloadTooLargeError,
    Result,
    TransientError,
    ValidationError,
)
from storage.codecs import StorageCodec
from storage.ports import (
    DecompressionLimits,
    ObjectNotFoundError,
    ObjectStoragePort,
)

logger = structlog.get_logger(__name__)


class _BatchMemoryLimitExceededError(Exception):
    """Internal signal raised when decoded raw batches exceed configured RAM budget."""


def _extract_unique_meter_serials(table: pa.Table) -> frozenset[str]:
    if table.num_rows == 0 or "meter_serial" not in table.column_names:
        return frozenset()
    unique_arr = pc.unique(table["meter_serial"].drop_null())
    return frozenset(
        str(val).strip() for val in unique_arr.to_pylist() if val is not None and str(val).strip()
    )


def _filter_assets_table(
    table: pa.Table,
    meter_serials: frozenset[str] | None,
) -> pa.Table:
    if meter_serials is None or table.num_rows == 0:
        return table
    if not meter_serials:
        return empty_table(table.schema)
    serial_arr = pa.array(sorted(meter_serials), type=pa.string())
    mask = pc.is_in(table["meter_serial"], value_set=serial_arr)
    return table.filter(mask)


class InMemoryMeterAssetSnapshot:
    """Compact in-memory MeterAssetSnapshotPort backed by a pre-built SCD-2 Arrow Table."""

    def __init__(self, assets: Sequence[MeterAssetVeeSnapshot] | pa.Table) -> None:
        self._table = (
            assets if isinstance(assets, pa.Table) else meter_assets_to_arrow_table(assets)
        )

    async def load_assets_table(
        self,
        meter_serials: frozenset[str] | None = None,
    ) -> Result[pa.Table, DomainError]:
        if meter_serials is None:
            return Result.ok(self._table)
        filtered = await asyncio.to_thread(_filter_assets_table, self._table, meter_serials)
        return Result.ok(filtered)


@dataclass(frozen=True)
class ProcessBronzeBatchCommand:
    """Co-located CQRS command to process one immutable Bronze AMI payload."""

    bronze_uri: str
    context: BatchIngestContext
    meter_assets: MeterAssetSnapshotPort | Sequence[MeterAssetVeeSnapshot] | pa.Table
    chunk_size: int = 50_000
    vee_policy: VeePolicy | None = None
    outage_clustering_policy: OutageClusteringPolicy | None = None
    decompression_limits: DecompressionLimits = field(default_factory=DecompressionLimits)


@dataclass(frozen=True)
class ProcessBronzeBatchResult:
    """Co-located CQRS outcome carrying the Zero-Loss BatchManifest, receipt, and Pre-VEE metrics."""

    manifest: BatchManifest
    silver_receipt: SilverCommitReceipt | None
    pre_vee: PreVeeResult | None
    was_idempotent_replay: bool = False


class ProcessBronzeBatchCoordinator:
    """Orchestrates streaming Bronze read, atomic manifest claim, Polars Pre-VEE, and Silver commit."""

    def __init__(
        self,
        *,
        storage: ObjectStoragePort,
        parser_registry: VendorParserRegistryPort,
        pre_vee_engine: PolarsPreVeeEngine,
        silver_sink: SilverReadingsSinkPort,
        manifest_repo: BatchManifestRepositoryPort,
        temp_dir: Path | None = None,
        max_decoded_table_bytes: int = MAX_UNCOMPRESSED_TABLE_BYTES,
    ) -> None:
        if max_decoded_table_bytes <= 0:
            raise ValueError("max_decoded_table_bytes must be positive")
        self._storage = storage
        self._parser_registry = parser_registry
        self._pre_vee_engine = pre_vee_engine
        self._silver_sink = silver_sink
        self._manifest_repo = manifest_repo
        self._temp_dir = temp_dir
        self._max_decoded_table_bytes = max_decoded_table_bytes

    async def _fail_manifest(self, manifest: BatchManifest) -> None:
        failed_res = manifest.mark_failed()
        if failed_res.is_ok:
            save_res = await self._manifest_repo.save(failed_res.unwrap())
            if save_res.is_err:
                logger.error(
                    "batch_manifest_mark_failed_save_error",
                    batch_id=manifest.id,
                    error=save_res.unwrap_err().message,
                )

    async def _resolve_assets_table(
        self,
        source: MeterAssetSnapshotPort | Sequence[MeterAssetVeeSnapshot] | pa.Table,
        *,
        meter_serials: frozenset[str] | None,
    ) -> Result[pa.Table, DomainError]:
        if isinstance(source, pa.Table):
            return Result.ok(await asyncio.to_thread(_filter_assets_table, source, meter_serials))
        if isinstance(source, Sequence):
            full_table = await asyncio.to_thread(meter_assets_to_arrow_table, source)
            return Result.ok(
                await asyncio.to_thread(_filter_assets_table, full_table, meter_serials)
            )
        return await source.load_assets_table(meter_serials=meter_serials)

    def _open_temp_spool(self) -> BinaryIO:
        spool_dir = str(self._temp_dir) if self._temp_dir is not None else None
        return tempfile.TemporaryFile(mode="w+b", dir=spool_dir)

    async def execute(
        self,
        command: ProcessBronzeBatchCommand,
        *,
        now_utc: datetime | None = None,
    ) -> Result[ProcessBronzeBatchResult, DomainError]:
        """Execute streaming Bronze -> Silver/Quarantine pipeline with crash-safe manifest transitions."""
        if now_utc is not None and (now_utc.tzinfo is None or now_utc.utcoffset() is None):
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="now_utc must be timezone-aware UTC.",
                    remediation_hint="Attach explicit UTC timezone info when invoking ProcessBronzeBatchCoordinator.",
                )
            )
        ts_now = (now_utc or datetime.now(UTC)).astimezone(UTC)
        ctx = (
            command.context
            if command.context.partition_date_utc is not None
            else replace(command.context, partition_date_utc=ts_now)
        )
        vendor_str = (
            ctx.hes_vendor.value if isinstance(ctx.hes_vendor, HesVendor) else str(ctx.hes_vendor)
        )

        # 1. Stream Bronze object -> incremental SHA-256 + incremental decompression to disk spool
        stream_res = await self._storage.open_read_stream(command.bronze_uri)
        if stream_res.is_err:
            err = stream_res.unwrap_err()
            if isinstance(err, ObjectNotFoundError):
                return Result.fail(
                    NotFoundError(
                        code="BRONZE_OBJECT_NOT_FOUND",
                        message=err.message,
                        remediation_hint=err.remediation_hint,
                    )
                )
            return Result.fail(err)

        codec = StorageCodec.detect_from_uri(command.bronze_uri)
        hasher = hashlib.sha256()
        bronze_bytes_count = 0
        raw_stream = stream_res.unwrap()

        async def _hashing_stream() -> AsyncIterator[bytes]:
            nonlocal bronze_bytes_count
            async for chunk in raw_stream:
                hasher.update(chunk)
                bronze_bytes_count += len(chunk)
                yield chunk

        try:
            temp_binary = await asyncio.to_thread(self._open_temp_spool)
        except OSError as exc:
            logger.exception("bronze_batch_spool_open_failed", batch_id=ctx.batch_id)
            return Result.fail(
                TransientError(
                    code="STORAGE_IO_ERROR",
                    message=f"Failed to create Bronze spool file for '{command.bronze_uri}': {exc}",
                    remediation_hint="Check worker temp directory disk space and permissions, then retry.",
                )
            )
        try:
            decomp_iter = StorageCodec.iter_decompress_stream(
                _hashing_stream(),
                codec,
                max_output_bytes=command.decompression_limits.max_output_bytes,
                max_compression_ratio=command.decompression_limits.max_compression_ratio,
            )
            try:
                async with contextlib.aclosing(decomp_iter):
                    async for decomp_res in decomp_iter:
                        if decomp_res.is_err:
                            err = decomp_res.unwrap_err()
                            logger.error(
                                "bronze_batch_decompress_failed",
                                batch_id=ctx.batch_id,
                                bronze_uri=command.bronze_uri,
                                error_code=err.code,
                                error=err.message,
                            )
                            return Result.fail(err)
                        await asyncio.to_thread(temp_binary.write, decomp_res.unwrap())
            except OSError as exc:
                logger.exception("bronze_batch_spool_write_failed", batch_id=ctx.batch_id)
                return Result.fail(
                    TransientError(
                        code="STORAGE_IO_ERROR",
                        message=f"Failed to write Bronze spool for '{command.bronze_uri}': {exc}",
                        remediation_hint="Check worker temp directory disk space, then retry.",
                    )
                )

            bronze_sha256 = hasher.hexdigest()

            # 2. Idempotency & crash-recovery claim via BatchManifest state machine
            existing = await self._manifest_repo.get_by_bronze_sha256(bronze_sha256)
            if existing is not None:
                if existing.status in (BatchStatus.NORMALIZED, BatchStatus.DELIVERED):
                    logger.info(
                        "bronze_batch_idempotent_hit",
                        batch_id=existing.id,
                        bronze_sha256=bronze_sha256,
                    )
                    return Result.ok(
                        ProcessBronzeBatchResult(
                            manifest=existing,
                            silver_receipt=None,
                            pre_vee=None,
                            was_idempotent_replay=True,
                        )
                    )
                if existing.status is BatchStatus.PROCESSING:
                    return Result.fail(
                        ConflictError(
                            code="BATCH_ALREADY_PROCESSING",
                            message=(
                                f"Bronze file '{command.bronze_uri}' (batch '{existing.id}') "
                                "is already actively processing."
                            ),
                            remediation_hint="Wait for the active worker to complete or fail before retrying.",
                        )
                    )
                claim_res = existing.mark_processing()
                if claim_res.is_err:
                    return Result.fail(claim_res.unwrap_err())
                claimed = claim_res.unwrap()
                ctx = replace(ctx, batch_id=claimed.id)
            else:
                init_res = BatchManifest.received(
                    batch_id=ctx.batch_id,
                    hes_vendor=vendor_str,
                    hes_endpoint_key=ctx.hes_endpoint_key,
                    bronze_uri=command.bronze_uri,
                    bronze_sha256=bronze_sha256,
                    bronze_bytes=bronze_bytes_count,
                    raw_row_count=0,
                    received_at_utc=ts_now,
                    correlation_id=ctx.correlation_id,
                )
                if init_res.is_err:
                    return Result.fail(init_res.unwrap_err())
                claim_res = init_res.unwrap().mark_processing()
                if claim_res.is_err:
                    return Result.fail(claim_res.unwrap_err())
                claimed = claim_res.unwrap()

            saved_claim = await self._manifest_repo.save(claimed)
            if saved_claim.is_err:
                return Result.fail(saved_claim.unwrap_err())
            active_manifest = saved_claim.unwrap()

            # Guard all post-claim execution so NO exception or cancellation can ever leave
            # BatchManifest permanently wedged in PROCESSING.
            finalized = False
            try:
                parser_res = self._parser_registry.resolve(ctx.hes_vendor)
                if parser_res.is_err:
                    return Result.fail(parser_res.unwrap_err())
                parser = parser_res.unwrap()

                await asyncio.to_thread(temp_binary.seek, 0)
                stream_parse_res = await asyncio.to_thread(
                    parser.parse_stream,
                    temp_binary,
                    ctx,
                    chunk_size=command.chunk_size,
                )
                if stream_parse_res.is_err:
                    return Result.fail(stream_parse_res.unwrap_err())

                max_table_bytes = self._max_decoded_table_bytes

                def _drain_batches() -> pa.Table:
                    batches: list[pa.RecordBatch] = []
                    decoded_bytes = 0
                    for batch in stream_parse_res.unwrap():
                        decoded_bytes += int(batch.nbytes)
                        if decoded_bytes > max_table_bytes:
                            raise _BatchMemoryLimitExceededError(
                                f"Decoded batch bytes ({decoded_bytes}) exceed safety limit "
                                f"({max_table_bytes} bytes)."
                            )
                        batches.append(batch)
                    return (
                        pa.Table.from_batches(batches, schema=RAW_PARSED_SCHEMA)
                        if batches
                        else empty_table(RAW_PARSED_SCHEMA)
                    )

                try:
                    raw_table = await asyncio.to_thread(_drain_batches)
                except StreamPayloadLimitExceededError as exc:
                    logger.error(
                        "bronze_batch_stream_payload_limit_exceeded",
                        batch_id=active_manifest.id,
                        bronze_uri=command.bronze_uri,
                        error_code=exc.code,
                        error=str(exc),
                    )
                    return Result.fail(
                        PayloadTooLargeError(
                            code=exc.code,
                            message=str(exc),
                            remediation_hint="Split oversized Bronze Parquet drops or raise max_uncompressed_parquet_bytes.",
                        )
                    )
                except _BatchMemoryLimitExceededError as exc:
                    logger.error(
                        "bronze_batch_memory_limit_exceeded",
                        batch_id=active_manifest.id,
                        bronze_uri=command.bronze_uri,
                        error=str(exc),
                    )
                    return Result.fail(
                        PayloadTooLargeError(
                            code="BATCH_MEMORY_LIMIT_EXCEEDED",
                            message=str(exc),
                            remediation_hint="Split oversized Bronze drops into smaller micro-batches or raise max_decoded_table_bytes.",
                        )
                    )

                counted_res = active_manifest.with_raw_row_count(raw_table.num_rows)
                if counted_res.is_err:
                    return Result.fail(counted_res.unwrap_err())
                active_manifest = counted_res.unwrap()

                # Scope MeterAsset SCD-2 load strictly to unique meter_serials present in this batch
                batch_serials = await asyncio.to_thread(_extract_unique_meter_serials, raw_table)
                assets_res = await self._resolve_assets_table(
                    command.meter_assets,
                    meter_serials=batch_serials,
                )
                if assets_res.is_err:
                    return Result.fail(assets_res.unwrap_err())

                vee_res = await asyncio.to_thread(
                    self._pre_vee_engine.evaluate,
                    raw_table,
                    context=ctx,
                    bronze_uri=command.bronze_uri,
                    meter_assets=assets_res.unwrap(),
                    vee_policy=command.vee_policy,
                    outage_clustering_policy=command.outage_clustering_policy,
                    now_utc=ts_now,
                )
                if vee_res.is_err:
                    return Result.fail(vee_res.unwrap_err())
                pre_vee = vee_res.unwrap()

                # Commit Quarantine FIRST (deterministic overwrite by batch_id), THEN Silver,
                # so a Quarantine write failure never leaves an orphan Silver append on retry.
                quarantine_res = await self._silver_sink.write_quarantine(
                    pre_vee.quarantine_table, ctx
                )
                if quarantine_res.is_err:
                    return Result.fail(quarantine_res.unwrap_err())
                quarantine_uri = quarantine_res.unwrap()

                silver_res = await self._silver_sink.write_silver(pre_vee.silver_table, ctx)
                if silver_res.is_err:
                    return Result.fail(silver_res.unwrap_err())
                receipt = silver_res.unwrap()

                normalized_res = active_manifest.mark_normalized(
                    silver_uri=receipt.silver_uri,
                    quarantine_uri=quarantine_uri,
                    valid_row_count=pre_vee.counts.valid_row_count,
                    quarantined_row_count=pre_vee.counts.quarantined_row_count,
                    duplicate_row_count=pre_vee.counts.duplicate_row_count,
                    normalized_at_utc=ts_now,
                )
                if normalized_res.is_err:
                    return Result.fail(normalized_res.unwrap_err())
                final_manifest = normalized_res.unwrap()

                saved_final = await self._manifest_repo.save(final_manifest)
                if saved_final.is_err:
                    return Result.fail(saved_final.unwrap_err())
                finalized = True

                logger.info(
                    "bronze_batch_pipeline_completed",
                    batch_id=final_manifest.id,
                    hes_vendor=vendor_str,
                    raw_row_count=final_manifest.raw_row_count,
                    valid_row_count=final_manifest.valid_row_count,
                    quarantined_row_count=final_manifest.quarantined_row_count,
                    duplicate_row_count=final_manifest.duplicate_row_count,
                    silver_uri=final_manifest.silver_uri,
                    quarantine_uri=final_manifest.quarantine_uri,
                )
                return Result.ok(
                    ProcessBronzeBatchResult(
                        manifest=final_manifest,
                        silver_receipt=receipt,
                        pre_vee=pre_vee,
                        was_idempotent_replay=False,
                    )
                )
            except (
                pa.ArrowException,
                pl.exceptions.PolarsError,
                OSError,
                ValueError,
                TypeError,
            ) as exc:
                logger.exception(
                    "bronze_batch_pipeline_unexpected_error",
                    batch_id=active_manifest.id,
                    bronze_uri=command.bronze_uri,
                )
                return Result.fail(
                    InternalError(
                        code="BRONZE_PIPELINE_FAILED",
                        message=f"Bronze batch processing failed for '{command.bronze_uri}': {exc}",
                        remediation_hint="Inspect Bronze file integrity and structured worker error logs, then retry.",
                    )
                )
            finally:
                if not finalized:
                    await self._fail_manifest(active_manifest)
        finally:
            with contextlib.suppress(OSError):
                await asyncio.to_thread(temp_binary.close)
