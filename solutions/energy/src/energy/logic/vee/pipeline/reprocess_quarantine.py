"""Surgical Quarantine Reprocess pipeline with Dry-Run Diff Preview, scope filters & manifest audit."""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import StrEnum

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import structlog

from energy.entities.models import (
    BatchManifest,
    BatchManifestRepositoryPort,
    BatchStatus,
    EnergyIdPrefix,
    HesVendor,
    MeterAssetVeeSnapshot,
    QuarantineReasonCode,
)
from energy.logic.vee.engine_rules.engine import PolarsPreVeeEngine
from energy.logic.vee.engine_rules.policy import (
    BatchAccountingCounts,
    OutageClusteringPolicy,
    PreVeeResult,
    VeePolicy,
)
from energy.logic.vee.pipeline.process_bronze_batch import (
    _extract_unique_meter_serials,
    _filter_assets_table,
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
    QUARANTINE_READINGS_SCHEMA,
    RAW_PARSED_SCHEMA,
    SILVER_READINGS_SCHEMA,
    empty_table,
    meter_assets_to_arrow_table,
    parquet_bytes_to_table,
)
from seedwork import (
    ConflictError,
    DomainError,
    InternalError,
    NotFoundError,
    Result,
    ValidationError,
    generate_id,
)
from storage.ports import (
    ObjectNotFoundError,
    ObjectStoragePort,
)

logger = structlog.get_logger(__name__)

_REQUIRED_QUARANTINE_COLUMNS: frozenset[str] = frozenset(
    {
        "batch_id",
        "bronze_uri",
        "row_index",
        "meter_serial",
        "service_point_id",
        "profile_type",
        "obis_code",
        "raw_captured_at",
        "raw_measured_at",
        "interval_minutes",
        "raw_value",
        "unit",
        "revision",
        "status_word",
        "reading_reason",
        "data_source",
        "voltage_v",
        "vendor_quality_flag",
        "reason_code",
        "reason_detail",
        "raw_byte_offset",
        "raw_byte_length",
    }
)


class ReprocessMode(StrEnum):
    """Explicit execution mode for Quarantine reprocessing (replaces boolean control coupling)."""

    DRY_RUN = "DRY_RUN"
    COMMIT = "COMMIT"


class SchemaErrorPolicy(StrEnum):
    """Explicit policy governing whether prior MALFORMED_RECORD_SCHEMA errors stay sticky."""

    PRESERVE_SCHEMA_ERRORS = "PRESERVE_SCHEMA_ERRORS"
    RECHECK_SCHEMA_ERRORS = "RECHECK_SCHEMA_ERRORS"


@dataclass(frozen=True)
class ReprocessQuarantineCommand:
    """Co-located CQRS command to preview or surgically reprocess a Quarantine Parquet snapshot."""

    quarantine_uri: str
    context: BatchIngestContext
    meter_assets: MeterAssetSnapshotPort | Sequence[MeterAssetVeeSnapshot] | pa.Table
    mode: ReprocessMode = ReprocessMode.DRY_RUN
    schema_error_policy: SchemaErrorPolicy = SchemaErrorPolicy.PRESERVE_SCHEMA_ERRORS
    meter_serials: frozenset[str] | None = None
    reason_codes: frozenset[QuarantineReasonCode] | None = None
    vee_policy: VeePolicy | None = None
    outage_clustering_policy: OutageClusteringPolicy | None = None
    reprocess_batch_id: str | None = None


@dataclass(frozen=True)
class ReprocessDryRunDiff:
    """Deterministic before/after reconciliation diff produced for preview and committed reprocess."""

    total_quarantined_evaluated: int
    would_promote_to_silver: int
    would_remain_quarantined: int
    would_drop_as_duplicate: int
    before_reason_counts: dict[str, int]
    after_reason_counts: dict[str, int]


@dataclass(frozen=True)
class ReprocessQuarantineResult:
    """Co-located CQRS result for Quarantine preview or committed surgical promotion."""

    reprocess_batch_id: str
    mode: ReprocessMode
    diff: ReprocessDryRunDiff
    pre_vee: PreVeeResult
    silver_receipt: SilverCommitReceipt | None = None
    remaining_quarantine_uri: str | None = None
    manifest: BatchManifest | None = None
    was_idempotent_replay: bool = False


def _validate_quarantine_schema(table: pa.Table) -> DomainError | None:
    missing = sorted(_REQUIRED_QUARANTINE_COLUMNS - set(table.column_names))
    if missing:
        return ValidationError(
            code="INVALID_QUARANTINE_SCHEMA",
            message=f"Quarantine Parquet file is missing required columns: {', '.join(missing)}.",
            remediation_hint="Verify the target URI points to a QUARANTINE_READINGS_SCHEMA Parquet file.",
        )
    return None


def _filter_quarantine_scope(
    table: pa.Table,
    *,
    meter_serials: frozenset[str] | None,
    reason_codes: frozenset[QuarantineReasonCode] | None,
) -> pa.Table:
    """Apply surgical single-meter / reason-code filtering via C++ PyArrow Compute."""
    filtered = table
    if filtered.num_rows == 0:
        return filtered
    if meter_serials is not None:
        if not meter_serials:
            return empty_table(filtered.schema)
        serial_set = pa.array(sorted(meter_serials), type=pa.string())
        filtered = filtered.filter(pc.is_in(filtered["meter_serial"], value_set=serial_set))
    if filtered.num_rows == 0:
        return filtered
    if reason_codes is not None:
        if not reason_codes:
            return empty_table(filtered.schema)
        reason_set = pa.array(sorted(rc.value for rc in reason_codes), type=pa.string())
        filtered = filtered.filter(pc.is_in(filtered["reason_code"], value_set=reason_set))
    return filtered


def _quarantine_table_to_raw_table(
    quarantine_table: pa.Table,
    *,
    schema_error_policy: SchemaErrorPolicy,
) -> tuple[pa.Table, pl.Series, pl.Series]:
    """Vectorized column-wise projection from QUARANTINE_READINGS_SCHEMA into RAW_PARSED_SCHEMA."""
    if quarantine_table.num_rows == 0:
        return (
            empty_table(RAW_PARSED_SCHEMA),
            pl.Series("_row_bronze_uri", [], dtype=pl.String),
            pl.Series("_row_original_batch_id", [], dtype=pl.String),
        )

    num_rows = quarantine_table.num_rows
    bronze_series_obj = pl.from_arrow(quarantine_table["bronze_uri"].combine_chunks())
    if not isinstance(bronze_series_obj, pl.Series):
        raise TypeError("Expected Polars Series for quarantine bronze_uri column.")
    bronze_uris = bronze_series_obj.cast(pl.String)

    batch_series_obj = pl.from_arrow(quarantine_table["batch_id"].combine_chunks())
    if not isinstance(batch_series_obj, pl.Series):
        raise TypeError("Expected Polars Series for quarantine batch_id column.")
    batch_series = batch_series_obj.cast(pl.String)

    if "original_batch_id" in quarantine_table.column_names:
        orig_obj = pl.from_arrow(quarantine_table["original_batch_id"].combine_chunks())
        if not isinstance(orig_obj, pl.Series):
            raise TypeError("Expected Polars Series for quarantine original_batch_id column.")
        orig_ids = orig_obj.cast(pl.String).fill_null(batch_series)
    else:
        orig_ids = batch_series

    if schema_error_policy is SchemaErrorPolicy.PRESERVE_SCHEMA_ERRORS:
        reason_arr = quarantine_table["reason_code"]
        detail_arr = quarantine_table["reason_detail"]
        schema_err_scalar = pa.scalar(
            QuarantineReasonCode.MALFORMED_RECORD_SCHEMA.value,
            type=pa.string(),
        )
        is_schema_err = pc.equal(reason_arr, schema_err_scalar)
        null_str = pa.scalar(None, type=pa.string())
        err_codes = pc.if_else(is_schema_err, reason_arr, null_str)
        err_details = pc.if_else(is_schema_err, detail_arr, null_str)
    else:
        err_codes = pa.nulls(num_rows, type=pa.string())
        err_details = pa.nulls(num_rows, type=pa.string())

    raw_table = pa.Table.from_arrays(
        [
            quarantine_table["row_index"],
            quarantine_table["meter_serial"],
            quarantine_table["service_point_id"],
            quarantine_table["profile_type"],
            quarantine_table["obis_code"],
            quarantine_table["raw_captured_at"],
            quarantine_table["raw_measured_at"],
            quarantine_table["interval_minutes"],
            quarantine_table["raw_value"],
            quarantine_table["unit"],
            quarantine_table["revision"],
            quarantine_table["status_word"],
            quarantine_table["reading_reason"],
            quarantine_table["data_source"],
            quarantine_table["voltage_v"],
            quarantine_table["vendor_quality_flag"],
            quarantine_table["raw_byte_offset"],
            quarantine_table["raw_byte_length"],
            err_codes,
            err_details,
        ],
        schema=RAW_PARSED_SCHEMA,
    )
    return raw_table, bronze_uris, orig_ids


def _count_reasons_vectorized(quarantine_table: pa.Table) -> dict[str, int]:
    """Count quarantine reason_code buckets via C++ PyArrow value_counts (<=7 distinct keys)."""
    if quarantine_table.num_rows == 0:
        return {}
    vc = pc.value_counts(quarantine_table["reason_code"])
    values_list = vc.field("values").to_pylist()
    counts_list = vc.field("counts").to_pylist()
    counts: dict[str, int] = {}
    for val, cnt in zip(values_list, counts_list, strict=True):
        if val is not None and cnt is not None:
            counts[str(val)] = int(cnt)
    return dict(sorted(counts.items()))


def _compute_reprocess_fingerprint(
    *,
    quarantine_uri: str,
    quarantine_sha256: str,
    meter_serials: frozenset[str] | None,
    reason_codes: frozenset[QuarantineReasonCode] | None,
) -> str:
    serial_part = "*" if meter_serials is None else ",".join(sorted(meter_serials))
    reason_part = "*" if reason_codes is None else ",".join(sorted(rc.value for rc in reason_codes))
    composite = f"{quarantine_uri}\x00{quarantine_sha256}\x00{serial_part}\x00{reason_part}"
    return hashlib.sha256(composite.encode("utf-8")).hexdigest()


class ReprocessQuarantineCoordinator:
    """Re-evaluates quarantined rows after asset/OBIS fixes with surgical scope & manifest audit."""

    def __init__(
        self,
        *,
        storage: ObjectStoragePort,
        pre_vee_engine: PolarsPreVeeEngine,
        silver_sink: SilverReadingsSinkPort,
        manifest_repo: BatchManifestRepositoryPort | None = None,
    ) -> None:
        self._storage = storage
        self._pre_vee_engine = pre_vee_engine
        self._silver_sink = silver_sink
        self._manifest_repo = manifest_repo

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

    async def preview(
        self,
        command: ReprocessQuarantineCommand,
        *,
        now_utc: datetime | None = None,
    ) -> Result[ReprocessQuarantineResult, DomainError]:
        """Run a read-only dry-run preview without mutating Silver, Quarantine, or BatchManifest."""
        return await self.execute(replace(command, mode=ReprocessMode.DRY_RUN), now_utc=now_utc)

    async def commit(
        self,
        command: ReprocessQuarantineCommand,
        *,
        now_utc: datetime | None = None,
    ) -> Result[ReprocessQuarantineResult, DomainError]:
        """Promote fixed quarantined rows to Silver with full lineage and manifest audit trail."""
        return await self.execute(replace(command, mode=ReprocessMode.COMMIT), now_utc=now_utc)

    async def execute(
        self,
        command: ReprocessQuarantineCommand,
        *,
        now_utc: datetime | None = None,
    ) -> Result[ReprocessQuarantineResult, DomainError]:
        """Preview or promote fixed quarantined rows with vectorized Arrow Compute & manifest audit."""
        if now_utc is not None and (now_utc.tzinfo is None or now_utc.utcoffset() is None):
            return Result.fail(
                ValidationError(
                    code="NAIVE_TIMESTAMP",
                    message="now_utc must be timezone-aware UTC.",
                    remediation_hint="Attach explicit UTC timezone info when invoking ReprocessQuarantineCoordinator.",
                )
            )
        ts_now = (now_utc or datetime.now(UTC)).astimezone(UTC)

        bytes_res = await self._storage.get_bytes(command.quarantine_uri)
        if bytes_res.is_err:
            err = bytes_res.unwrap_err()
            if isinstance(err, ObjectNotFoundError):
                return Result.fail(
                    NotFoundError(
                        code="QUARANTINE_OBJECT_NOT_FOUND",
                        message=err.message,
                        remediation_hint=err.remediation_hint,
                    )
                )
            return Result.fail(err)
        quarantine_bytes = bytes_res.unwrap()
        quarantine_sha256 = hashlib.sha256(quarantine_bytes).hexdigest()
        reprocess_fingerprint = _compute_reprocess_fingerprint(
            quarantine_uri=command.quarantine_uri,
            quarantine_sha256=quarantine_sha256,
            meter_serials=command.meter_serials,
            reason_codes=command.reason_codes,
        )

        decoded_res = await asyncio.to_thread(parquet_bytes_to_table, quarantine_bytes)
        if decoded_res.is_err:
            return Result.fail(decoded_res.unwrap_err())
        quarantine_table = decoded_res.unwrap()

        schema_err = _validate_quarantine_schema(quarantine_table)
        if schema_err is not None:
            return Result.fail(schema_err)

        try:
            scoped_table = await asyncio.to_thread(
                _filter_quarantine_scope,
                quarantine_table,
                meter_serials=command.meter_serials,
                reason_codes=command.reason_codes,
            )
            before_reasons = await asyncio.to_thread(_count_reasons_vectorized, scoped_table)
        except (pa.ArrowException, ValueError, TypeError) as exc:
            logger.exception(
                "quarantine_reprocess_schema_incompatible",
                quarantine_uri=command.quarantine_uri,
            )
            return Result.fail(
                ValidationError(
                    code="INVALID_QUARANTINE_SCHEMA",
                    message=f"Quarantine Parquet schema is incompatible: {exc}",
                    remediation_hint="Verify column types conform to QUARANTINE_READINGS_SCHEMA.",
                )
            )

        # Perform idempotency/in-flight check in BOTH DRY_RUN and COMMIT modes so preview
        # accurately reflects whether a live commit would execute or replay as an idempotent no-op.
        existing_manifest: BatchManifest | None = None
        if self._manifest_repo is not None:
            existing_manifest = await self._manifest_repo.get_by_bronze_sha256(
                reprocess_fingerprint
            )
            if existing_manifest is not None and existing_manifest.status in (
                BatchStatus.NORMALIZED,
                BatchStatus.DELIVERED,
            ):
                replay_diff = ReprocessDryRunDiff(
                    total_quarantined_evaluated=existing_manifest.raw_row_count,
                    would_promote_to_silver=0,
                    would_remain_quarantined=existing_manifest.quarantined_row_count,
                    would_drop_as_duplicate=existing_manifest.duplicate_row_count,
                    before_reason_counts=before_reasons,
                    after_reason_counts={},
                )
                return Result.ok(
                    ReprocessQuarantineResult(
                        reprocess_batch_id=existing_manifest.id,
                        mode=command.mode,
                        diff=replay_diff,
                        pre_vee=PreVeeResult(
                            silver_table=empty_table(SILVER_READINGS_SCHEMA),
                            quarantine_table=empty_table(QUARANTINE_READINGS_SCHEMA),
                            counts=BatchAccountingCounts(
                                raw_row_count=existing_manifest.raw_row_count,
                                valid_row_count=existing_manifest.valid_row_count,
                                quarantined_row_count=existing_manifest.quarantined_row_count,
                                duplicate_row_count=existing_manifest.duplicate_row_count,
                            ),
                            outage_clusters=(),
                            rollover_adjusted_count=0,
                        ),
                        manifest=existing_manifest,
                        remaining_quarantine_uri=existing_manifest.quarantine_uri,
                        was_idempotent_replay=True,
                    )
                )
            if existing_manifest is not None and existing_manifest.status is BatchStatus.PROCESSING:
                return Result.fail(
                    ConflictError(
                        code="REPROCESS_ALREADY_IN_PROGRESS",
                        message=(
                            f"Quarantine snapshot '{command.quarantine_uri}' is already "
                            "being reprocessed."
                        ),
                        remediation_hint="Wait for the active reprocess workflow to complete.",
                    )
                )

        try:
            raw_table, row_bronze_uris, row_orig_ids = await asyncio.to_thread(
                _quarantine_table_to_raw_table,
                scoped_table,
                schema_error_policy=command.schema_error_policy,
            )
            target_serials = await asyncio.to_thread(_extract_unique_meter_serials, raw_table)
        except (pa.ArrowException, pl.exceptions.PolarsError, ValueError, TypeError) as exc:
            logger.exception(
                "quarantine_reprocess_raw_conversion_failed",
                quarantine_uri=command.quarantine_uri,
            )
            return Result.fail(
                ValidationError(
                    code="INVALID_QUARANTINE_SCHEMA",
                    message=f"Failed to convert Quarantine table to RAW_PARSED_SCHEMA: {exc}",
                    remediation_hint="Verify Quarantine columns conform to QUARANTINE_READINGS_SCHEMA.",
                )
            )
        assets_res = await self._resolve_assets_table(
            command.meter_assets,
            meter_serials=target_serials,
        )
        if assets_res.is_err:
            return Result.fail(assets_res.unwrap_err())

        reprocess_batch_id = (
            existing_manifest.id
            if existing_manifest is not None
            else (command.reprocess_batch_id or generate_id(EnergyIdPrefix.BATCH_MANIFEST))
        )
        reprocess_ctx = replace(
            command.context,
            batch_id=reprocess_batch_id,
            partition_date_utc=command.context.partition_date_utc or ts_now,
            original_batch_id=command.context.original_batch_id or command.context.batch_id,
        )

        try:
            vee_res = await asyncio.to_thread(
                self._pre_vee_engine.evaluate,
                raw_table,
                context=reprocess_ctx,
                bronze_uri=command.quarantine_uri,
                meter_assets=assets_res.unwrap(),
                vee_policy=command.vee_policy,
                outage_clustering_policy=command.outage_clustering_policy,
                now_utc=ts_now,
                row_bronze_uris=row_bronze_uris,
                row_original_batch_ids=row_orig_ids,
            )
        except (pa.ArrowException, pl.exceptions.PolarsError, ValueError, TypeError) as exc:
            logger.exception(
                "quarantine_reprocess_pre_vee_failed",
                quarantine_uri=command.quarantine_uri,
            )
            return Result.fail(
                ValidationError(
                    code="QUARANTINE_PRE_VEE_FAILED",
                    message=f"Pre-VEE evaluation failed on Quarantine snapshot: {exc}",
                    remediation_hint="Inspect Quarantine snapshot schema and Pre-VEE policy.",
                )
            )
        if vee_res.is_err:
            return Result.fail(vee_res.unwrap_err())
        pre_vee = vee_res.unwrap()

        after_reasons = await asyncio.to_thread(_count_reasons_vectorized, pre_vee.quarantine_table)
        diff = ReprocessDryRunDiff(
            total_quarantined_evaluated=pre_vee.counts.raw_row_count,
            would_promote_to_silver=pre_vee.counts.valid_row_count,
            would_remain_quarantined=pre_vee.counts.quarantined_row_count,
            would_drop_as_duplicate=pre_vee.counts.duplicate_row_count,
            before_reason_counts=before_reasons,
            after_reason_counts=after_reasons,
        )

        if command.mode is ReprocessMode.DRY_RUN:
            logger.info(
                "quarantine_reprocess_dry_run",
                quarantine_uri=command.quarantine_uri,
                evaluated=diff.total_quarantined_evaluated,
                would_promote=diff.would_promote_to_silver,
                would_remain=diff.would_remain_quarantined,
            )
            return Result.ok(
                ReprocessQuarantineResult(
                    reprocess_batch_id=reprocess_batch_id,
                    mode=ReprocessMode.DRY_RUN,
                    diff=diff,
                    pre_vee=pre_vee,
                )
            )

        # If 0 rows promoted in COMMIT mode, nothing is written to Silver and the original
        # quarantine_uri remains actionable once missing assets/OBIS rules are fixed.
        if pre_vee.silver_table.num_rows == 0:
            logger.info(
                "quarantine_reprocess_zero_promoted_noop",
                reprocess_batch_id=reprocess_batch_id,
                quarantine_uri=command.quarantine_uri,
                remaining_quarantined_rows=diff.would_remain_quarantined,
            )
            return Result.ok(
                ReprocessQuarantineResult(
                    reprocess_batch_id=reprocess_batch_id,
                    mode=ReprocessMode.COMMIT,
                    diff=diff,
                    pre_vee=pre_vee,
                    silver_receipt=None,
                    remaining_quarantine_uri=command.quarantine_uri
                    if pre_vee.quarantine_table.num_rows > 0
                    else None,
                    manifest=None,
                )
            )

        # Claim child audit BatchManifest before committing Quarantine & Silver
        active_manifest: BatchManifest | None = None
        if self._manifest_repo is not None:
            vendor_str = (
                reprocess_ctx.hes_vendor.value
                if isinstance(reprocess_ctx.hes_vendor, HesVendor)
                else str(reprocess_ctx.hes_vendor)
            )
            if existing_manifest is not None:
                claimed_res = existing_manifest.mark_processing()
            else:
                init_res = BatchManifest.received(
                    batch_id=reprocess_batch_id,
                    hes_vendor=vendor_str,
                    hes_endpoint_key=reprocess_ctx.hes_endpoint_key,
                    bronze_uri=command.quarantine_uri,
                    bronze_sha256=reprocess_fingerprint,
                    bronze_bytes=len(quarantine_bytes),
                    raw_row_count=pre_vee.counts.raw_row_count,
                    received_at_utc=ts_now,
                    correlation_id=reprocess_ctx.correlation_id,
                )
                if init_res.is_err:
                    return Result.fail(init_res.unwrap_err())
                claimed_res = init_res.unwrap().mark_processing()
            if claimed_res.is_err:
                return Result.fail(claimed_res.unwrap_err())
            saved_claim = await self._manifest_repo.save(claimed_res.unwrap())
            if saved_claim.is_err:
                return Result.fail(saved_claim.unwrap_err())
            active_manifest = saved_claim.unwrap()

        async def _mark_failed_if_tracked() -> None:
            if active_manifest is not None and self._manifest_repo is not None:
                failed = active_manifest.mark_failed()
                if failed.is_ok:
                    save_res = await self._manifest_repo.save(failed.unwrap())
                    if save_res.is_err:
                        logger.error(
                            "reprocess_manifest_mark_failed_save_error",
                            batch_id=active_manifest.id,
                            error=save_res.unwrap_err().message,
                        )

        finalized = False
        try:
            # Write remaining Quarantine FIRST, THEN commit promoted Silver rows
            remaining_q_res = await self._silver_sink.write_quarantine(
                pre_vee.quarantine_table, reprocess_ctx
            )
            if remaining_q_res.is_err:
                return Result.fail(remaining_q_res.unwrap_err())
            remaining_q_uri = remaining_q_res.unwrap()

            silver_res = await self._silver_sink.write_silver(pre_vee.silver_table, reprocess_ctx)
            if silver_res.is_err:
                return Result.fail(silver_res.unwrap_err())
            silver_receipt = silver_res.unwrap()

            final_manifest: BatchManifest | None = None
            if active_manifest is not None and self._manifest_repo is not None:
                norm_res = active_manifest.mark_normalized(
                    silver_uri=silver_receipt.silver_uri,
                    quarantine_uri=remaining_q_uri,
                    valid_row_count=pre_vee.counts.valid_row_count,
                    quarantined_row_count=pre_vee.counts.quarantined_row_count,
                    duplicate_row_count=pre_vee.counts.duplicate_row_count,
                    normalized_at_utc=ts_now,
                )
                if norm_res.is_err:
                    return Result.fail(norm_res.unwrap_err())
                saved_final = await self._manifest_repo.save(norm_res.unwrap())
                if saved_final.is_err:
                    return Result.fail(saved_final.unwrap_err())
                final_manifest = saved_final.unwrap()

            finalized = True
            logger.info(
                "quarantine_reprocess_committed",
                reprocess_batch_id=reprocess_batch_id,
                quarantine_uri=command.quarantine_uri,
                promoted_rows=diff.would_promote_to_silver,
                remaining_quarantined_rows=diff.would_remain_quarantined,
                remaining_quarantine_uri=remaining_q_uri,
            )
            return Result.ok(
                ReprocessQuarantineResult(
                    reprocess_batch_id=reprocess_batch_id,
                    mode=ReprocessMode.COMMIT,
                    diff=diff,
                    pre_vee=pre_vee,
                    silver_receipt=silver_receipt,
                    remaining_quarantine_uri=remaining_q_uri,
                    manifest=final_manifest,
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
                "quarantine_reprocess_unexpected_error",
                reprocess_batch_id=reprocess_batch_id,
                quarantine_uri=command.quarantine_uri,
            )
            return Result.fail(
                InternalError(
                    code="QUARANTINE_REPROCESS_FAILED",
                    message=f"Quarantine reprocess failed for '{command.quarantine_uri}': {exc}",
                    remediation_hint="Inspect Quarantine object and Silver sink logs, then retry.",
                )
            )
        finally:
            if not finalized:
                await _mark_failed_if_tracked()
