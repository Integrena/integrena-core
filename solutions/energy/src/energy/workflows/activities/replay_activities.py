"""Real Stage 0-3 Temporal Replay activities executing HES refetch, Pre-VEE, Quarantine, and Egress."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import tempfile
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import replace
from datetime import UTC, datetime
from typing import BinaryIO

import pyarrow as pa
import structlog
from temporalio import activity

from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryLedgerRepositoryPort,
    DeliveryStatus,
    IdempotencyPayloadMismatchError,
)
from energy.entities.models import (
    BatchManifest,
    BatchManifestRepositoryPort,
    BatchStatus,
    DeliverySourceRefType,
    EnergyIdPrefix,
    ExtractionJobRepositoryPort,
    ExtractionSliceStatus,
    HesVendor,
    MeterAssetRepositoryPort,
    MeterHesBindingRepositoryPort,
    ServiceOrderRepositoryPort,
    TargetSystem,
    WorkOrderRepositoryPort,
)
from energy.logic.vee.engine_rules import PolarsPreVeeEngine
from energy.logic.vee.pipeline import (
    ReprocessMode,
    ReprocessQuarantineCommand,
    ReprocessQuarantineCoordinator,
    SchemaErrorPolicy,
)
from energy.logic.vee.ports import (
    BatchIngestContext,
    StreamPayloadLimitExceededError,
    VendorParserRegistryPort,
)
from energy.logic.vee.schemas.arrow_schemas import (
    RAW_PARSED_SCHEMA,
    empty_table,
    meter_assets_to_arrow_table,
    parquet_bytes_to_table,
    table_to_parquet_bytes,
)
from energy.logic.vee.sinks import ParquetSilverSink
from energy.normalizers.parsers import default_vendor_parser_registry
from energy.workflows.activities._errors import raise_for_domain_error
from energy.workflows.contracts import (
    ReplayKind,
    ReplayWorkflowInput,
    ReplayWorkflowOutcomeDto,
)
from energy.workflows.gateways.enterprise import (
    ErpConnectorRegistry,
    MdmEgressRegistry,
)
from energy.workflows.gateways.hes import HesConnectorRegistry
from energy.workflows.gateways.ports import (
    BatchDeliveryMetadata,
    HesSliceDispatchSpec,
)
from replay import REPLAY_ID_PREFIX
from security import scrub_string_value
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    NotFoundError,
    PayloadTooLargeError,
    Result,
    ValidationError,
    generate_id,
)
from storage import (
    DecompressionLimits,
    ObjectStoragePort,
    StorageLayer,
)
from storage.codecs import StorageCodec
from temporal import ActivityQueueTarget, activity_tier, raise_temporal_non_retryable_error

logger = structlog.get_logger(__name__)

_EDITABLE_QUARANTINE_STR_COLS: frozenset[str] = frozenset(
    {
        "meter_serial",
        "service_point_id",
        "profile_type",
        "obis_code",
        "raw_captured_at",
        "raw_measured_at",
        "raw_value",
        "unit",
        "vendor_quality_flag",
    }
)
_EDITABLE_QUARANTINE_FLOAT_COLS: frozenset[str] = frozenset({"voltage_v"})
_EDITABLE_QUARANTINE_INT_COLS: frozenset[str] = frozenset(
    {"interval_minutes", "revision", "reading_reason", "data_source"}
)
_EDITABLE_QUARANTINE_INT64_COLS: frozenset[str] = frozenset({"status_word"})


class _RepositoryMeterAssetSnapshot:
    """Lazy MeterAssetSnapshotPort backed by MeterAssetRepositoryPort for replay Pre-VEE."""

    def __init__(self, repo: MeterAssetRepositoryPort | None) -> None:
        self._repo = repo

    async def load_assets_table(
        self,
        meter_serials: frozenset[str] | None = None,
    ) -> Result[pa.Table, DomainError]:
        if self._repo is None or not meter_serials:
            return Result.ok(meter_assets_to_arrow_table(()))
        # All SCD-2 versions: historical replays use the meter spec effective at reading time.
        snapshots = await self._repo.list_vee_snapshots_by_serials(sorted(meter_serials))
        table = await asyncio.to_thread(meter_assets_to_arrow_table, tuple(snapshots))
        return Result.ok(table)


def _extract_unique_serials(table: pa.Table) -> frozenset[str]:
    if table.num_rows == 0 or "meter_serial" not in table.column_names:
        return frozenset()
    return frozenset(
        str(val).strip()
        for val in table["meter_serial"].to_pylist()
        if val is not None and str(val).strip()
    )


def _parse_vendor_slug(raw: str) -> HesVendor | str:
    cleaned = raw.strip().lower()
    try:
        return HesVendor(cleaned)
    except ValueError:
        return cleaned


_QUARANTINE_SELECTOR_KEYS: frozenset[str] = frozenset(
    {
        "target_meter_serial",
        "target_row_indices",
        "match",
        "apply_to_all_rows",
        "field_overrides",
        "set",
    }
)


def _resolve_quarantine_target_indices(
    table: pa.Table,
    payload_override: JsonDict,
) -> Result[frozenset[int], DomainError]:
    """Resolve which row indices in a Quarantine Parquet table an override is allowed to mutate.

    Prevents silent multi-meter data corruption: for tables with >1 row, callers MUST specify
    ``target_meter_serial``, ``match``, ``target_row_indices``, or explicit ``apply_to_all_rows=True``.
    """
    num_rows = table.num_rows
    if num_rows == 0:
        return Result.ok(frozenset())

    apply_all = payload_override.get("apply_to_all_rows") is True
    raw_indices = payload_override.get("target_row_indices")
    target_serial = payload_override.get("target_meter_serial")
    raw_match = payload_override.get("match")

    has_selector = (
        apply_all
        or isinstance(raw_indices, list)
        or (isinstance(target_serial, str) and bool(target_serial.strip()))
        or (isinstance(raw_match, Mapping) and len(raw_match) > 0)
    )
    if num_rows > 1 and not has_selector:
        return Result.fail(
            ValidationError(
                code="AMBIGUOUS_QUARANTINE_OVERRIDE",
                message=(
                    f"Quarantine artifact contains {num_rows} rows; payload_override must target "
                    "specific rows via 'target_meter_serial', 'match', 'target_row_indices', or "
                    "explicit 'apply_to_all_rows': true."
                ),
                remediation_hint=(
                    "Supply {'target_meter_serial': '<old>', 'field_overrides': {'meter_serial': '<new>'}}."
                ),
            )
        )
    if apply_all or (num_rows == 1 and not has_selector):
        return Result.ok(frozenset(range(num_rows)))

    matched: set[int] = set(range(num_rows))
    if isinstance(raw_indices, list):
        explicit: set[int] = {
            idx
            for idx in raw_indices
            if isinstance(idx, int) and not isinstance(idx, bool) and 0 <= idx < num_rows
        }
        matched &= explicit

    rows_py = table.to_pylist()
    if isinstance(target_serial, str) and target_serial.strip():
        needle = target_serial.strip()
        matched &= {
            i for i, row in enumerate(rows_py) if str(row.get("meter_serial") or "") == needle
        }

    if isinstance(raw_match, Mapping):
        for col_name, expected in raw_match.items():
            matched &= {
                i
                for i, row in enumerate(rows_py)
                if str(row.get(str(col_name)) or "") == str(expected)
            }

    return Result.ok(frozenset(matched))


def _apply_quarantine_overrides(
    table: pa.Table,
    payload_override: JsonDict | None,
) -> Result[tuple[pa.Table, bool], DomainError]:
    if not payload_override or table.num_rows == 0:
        return Result.ok((table, False))

    raw_overrides = payload_override.get("field_overrides") or payload_override.get("set")
    overrides: Mapping[str, object] = (
        raw_overrides
        if isinstance(raw_overrides, Mapping)
        else {k: v for k, v in payload_override.items() if k not in _QUARANTINE_SELECTOR_KEYS}
    )
    if not overrides:
        return Result.ok((table, False))

    indices_res = _resolve_quarantine_target_indices(table, payload_override)
    if indices_res.is_err:
        return Result.fail(indices_res.unwrap_err())
    target_indices = indices_res.unwrap()
    if not target_indices:
        return Result.ok((table, False))

    updated = table
    changed = False
    for col_name, override_val in overrides.items():
        if col_name not in updated.column_names:
            continue
        col_idx = updated.column_names.index(col_name)
        existing_vals = updated.column(col_idx).to_pylist()
        if (
            col_name in _EDITABLE_QUARANTINE_STR_COLS
            and isinstance(override_val, (str, int, float))
            and not isinstance(override_val, bool)
        ):
            new_vals = [
                str(override_val) if row_i in target_indices else cur
                for row_i, cur in enumerate(existing_vals)
            ]
            updated = updated.set_column(col_idx, col_name, pa.array(new_vals, type=pa.string()))
            changed = True
        elif (
            col_name in _EDITABLE_QUARANTINE_FLOAT_COLS
            and isinstance(override_val, (int, float))
            and not isinstance(override_val, bool)
        ):
            new_vals = [
                float(override_val) if row_i in target_indices else cur
                for row_i, cur in enumerate(existing_vals)
            ]
            updated = updated.set_column(col_idx, col_name, pa.array(new_vals, type=pa.float64()))
            changed = True
        elif (
            col_name in _EDITABLE_QUARANTINE_INT_COLS
            and isinstance(override_val, int)
            and not isinstance(override_val, bool)
        ):
            new_vals = [
                int(override_val) if row_i in target_indices else cur
                for row_i, cur in enumerate(existing_vals)
            ]
            updated = updated.set_column(col_idx, col_name, pa.array(new_vals, type=pa.int32()))
            changed = True
        elif (
            col_name in _EDITABLE_QUARANTINE_INT64_COLS
            and isinstance(override_val, int)
            and not isinstance(override_val, bool)
        ):
            new_vals = [
                int(override_val) if row_i in target_indices else cur
                for row_i, cur in enumerate(existing_vals)
            ]
            updated = updated.set_column(col_idx, col_name, pa.array(new_vals, type=pa.int64()))
            changed = True
    return Result.ok((updated, changed))


def _manifest_uri_for(job_id: str, hes_vendor: str, hes_endpoint_key: str) -> str:
    safe_ep = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in hes_endpoint_key)
    ep_hash = hashlib.sha256(hes_endpoint_key.encode("utf-8")).hexdigest()[:8]
    return f"audit/mdm_extract_manifests/{job_id}/{hes_vendor}/{safe_ep}_{ep_hash}.json"


def _extract_string_list(raw: object) -> tuple[str, ...]:
    if not isinstance(raw, list):
        return ()
    return tuple(item.strip() for item in raw if isinstance(item, str) and item.strip())


def _merge_json_override(base: JsonDict | None, override: JsonDict | None) -> JsonDict:
    merged: JsonDict = dict(base) if base is not None else {}
    if override:
        for key, value in override.items():
            merged[key] = value
    return merged


class ReplayActivities:
    """Executes real Stage 0-3 replays across HES, Bronze Pre-VEE, Quarantine, and MDM/ERP Egress."""

    def __init__(
        self,
        *,
        extraction_job_repo: ExtractionJobRepositoryPort,
        object_storage: ObjectStoragePort,
        batch_manifest_repo: BatchManifestRepositoryPort | None = None,
        meter_asset_repo: MeterAssetRepositoryPort | None = None,
        hes_binding_repo: MeterHesBindingRepositoryPort | None = None,
        delivery_ledger_repo: DeliveryLedgerRepositoryPort | None = None,
        service_order_repo: ServiceOrderRepositoryPort | None = None,
        work_order_repo: WorkOrderRepositoryPort | None = None,
        hes_registry: HesConnectorRegistry | None = None,
        mdm_registry: MdmEgressRegistry | None = None,
        erp_registry: ErpConnectorRegistry | None = None,
        parser_registry: VendorParserRegistryPort | None = None,
        pre_vee_engine: PolarsPreVeeEngine | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._extraction_job_repo = extraction_job_repo
        self._object_storage = object_storage
        self._batch_manifest_repo = batch_manifest_repo
        self._meter_asset_repo = meter_asset_repo
        self._hes_binding_repo = hes_binding_repo
        self._delivery_ledger_repo = delivery_ledger_repo
        self._service_order_repo = service_order_repo
        self._work_order_repo = work_order_repo
        self._hes_registry = hes_registry
        self._mdm_registry = mdm_registry
        self._erp_registry = erp_registry
        self._parser_registry = parser_registry or default_vendor_parser_registry()
        self._pre_vee_engine = pre_vee_engine or PolarsPreVeeEngine()
        self._silver_sink = ParquetSilverSink(object_storage)
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name="energy.execute_replay")
    async def execute_replay(self, cmd: ReplayWorkflowInput) -> ReplayWorkflowOutcomeDto:
        """Route to the real Stage 0-3 replay handler matching cmd.replay_kind."""
        normalized_kind = cmd.replay_kind.strip().upper()
        try:
            kind = ReplayKind(normalized_kind)
        except ValueError:
            raise_temporal_non_retryable_error(
                code="UNSUPPORTED_REPLAY_KIND",
                message=f"Unsupported replay_kind '{cmd.replay_kind}'.",
            )

        if kind is ReplayKind.SLICE_REPLAY:
            outcome = await self._execute_slice_replay(cmd)
        elif kind is ReplayKind.BRONZE_REPLAY:
            outcome = await self._execute_bronze_replay(cmd)
        elif kind is ReplayKind.QUARANTINE_REPROCESS:
            outcome = await self._execute_quarantine_reprocess(cmd)
        else:
            outcome = await self._execute_delivery_replay(cmd)

        logger.info(
            "replay_executed",
            replay_kind=outcome.replay_kind,
            target_id=outcome.target_id,
            correlation_id=cmd.correlation_id,
            actor_subject=cmd.actor_subject,
            trace_id=cmd.trace_id,
            status=outcome.status,
            output_artifact_uri=outcome.output_artifact_uri,
            delivery_ledger_id=outcome.delivery_ledger_id,
            external_ack_id=outcome.external_ack_id,
            promoted_row_count=outcome.promoted_row_count,
            detail=outcome.detail,
        )
        return outcome

    async def _resolve_slice_serials(
        self,
        *,
        job_id: str,
        hes_vendor: str,
        hes_endpoint_key: str,
        payload_override: JsonDict | None,
    ) -> tuple[str, ...]:
        if payload_override:
            override_serials = _extract_string_list(payload_override.get("meter_serials"))
            if override_serials:
                return override_serials

        manifest_uri = _manifest_uri_for(job_id, hes_vendor, hes_endpoint_key)
        exists_res = await self._object_storage.exists(manifest_uri)
        if exists_res.is_ok and exists_res.unwrap():
            blob_res = await self._object_storage.get_bytes(manifest_uri)
            if blob_res.is_ok:
                try:
                    parsed: object = json.loads(blob_res.unwrap().decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    parsed = None
                serials = _extract_string_list(parsed)
                if serials:
                    return serials

        if self._hes_binding_repo is not None:
            bindings = await self._hes_binding_repo.list_by_hes(
                hes_vendor,
                hes_endpoint_key,
                limit=1000,
            )
            if not bindings:
                bindings = await self._hes_binding_repo.list_by_hes(hes_vendor, limit=1000)
            return tuple(binding.meter_serial for binding in bindings)
        return ()

    async def _execute_slice_replay(self, cmd: ReplayWorkflowInput) -> ReplayWorkflowOutcomeDto:
        now_utc = self._clock()
        slc = await self._extraction_job_repo.get_slice_by_id(cmd.target_id)
        if slc is None:
            raise_temporal_non_retryable_error(
                code="EXTRACTION_SLICE_NOT_FOUND",
                message=f"Extraction slice '{cmd.target_id}' was not found for Stage 0 replay.",
            )
        if self._hes_registry is None:
            raise_temporal_non_retryable_error(
                code="HES_REGISTRY_UNAVAILABLE",
                message="HesConnectorRegistry is not configured on ReplayActivities.",
            )
        conn_res = self._hes_registry.resolve(slc.hes_vendor)
        if conn_res.is_err:
            raise_for_domain_error(conn_res.unwrap_err())

        serials = await self._resolve_slice_serials(
            job_id=slc.job_id,
            hes_vendor=slc.hes_vendor,
            hes_endpoint_key=slc.hes_endpoint_key,
            payload_override=cmd.payload_override,
        )
        if not serials:
            raise_temporal_non_retryable_error(
                code="NO_SLICE_METERS_RESOLVED",
                message=(
                    f"Unable to resolve meter serials for slice '{slc.id}' "
                    f"(hes_vendor={slc.hes_vendor}, endpoint={slc.hes_endpoint_key})."
                ),
            )

        replay_suffix = cmd.trace_id or generate_id(REPLAY_ID_PREFIX)
        spec = HesSliceDispatchSpec(
            slice_id=slc.id,
            job_id=slc.job_id,
            correlation_id=cmd.correlation_id,
            hes_vendor=slc.hes_vendor,
            hes_endpoint_key=slc.hes_endpoint_key,
            meter_serials=serials,
            range_start_utc=slc.slice_start_utc,
            range_end_utc=slc.slice_end_utc,
            callback_url=None,
            idempotency_key=f"replay:slice:{slc.id}:{replay_suffix}",
        )
        dispatch_res = await conn_res.unwrap().dispatch_interval_extract(spec)
        if dispatch_res.is_err:
            raise_for_domain_error(dispatch_res.unwrap_err())
        ack = dispatch_res.unwrap()
        external_ack_id = ack.external_request_id
        delivery_ledger_id = ack.delivery_ledger_id
        detail = (
            f"Dispatched HES refetch for slice '{slc.id}' ({slc.hes_vendor}, "
            f"{len(serials)} meters, ack={ack.external_request_id})"
        )

        update_res = await self._extraction_job_repo.update_slice_status(
            slice_id=cmd.target_id,
            status=ExtractionSliceStatus.DISPATCHED,
            updated_at_utc=now_utc,
        )
        if update_res.is_err:
            err = update_res.unwrap_err()
            if not isinstance(err, (NotFoundError, ConflictError)):
                raise_for_domain_error(err)
            logger.info(
                "replay_slice_status_unchanged",
                target_id=cmd.target_id,
                reason_code=err.code,
            )

        return ReplayWorkflowOutcomeDto(
            replay_kind=ReplayKind.SLICE_REPLAY.value,
            target_id=cmd.target_id,
            status="COMPLETED",
            detail=detail,
            delivery_ledger_id=delivery_ledger_id,
            external_ack_id=external_ack_id,
        )

    async def _execute_bronze_replay(self, cmd: ReplayWorkflowInput) -> ReplayWorkflowOutcomeDto:
        now_utc = self._clock()
        original_batch: BatchManifest | None = None
        if self._batch_manifest_repo is not None:
            original_batch = await self._batch_manifest_repo.get_by_id(cmd.target_id)

        bronze_uri = cmd.artifact_uri or (
            original_batch.bronze_uri if original_batch is not None else None
        )
        if not bronze_uri or not bronze_uri.strip():
            raise_temporal_non_retryable_error(
                code="BRONZE_ARTIFACT_MISSING",
                message=f"No Bronze artifact URI found for target '{cmd.target_id}'.",
            )
        bronze_uri = bronze_uri.strip()

        exists_res = await self._object_storage.exists(bronze_uri)
        if exists_res.is_err:
            raise_for_domain_error(exists_res.unwrap_err())
        if not exists_res.unwrap():
            raise_temporal_non_retryable_error(
                code="REPLAY_ARTIFACT_NOT_FOUND",
                message=f"Object Storage artifact '{bronze_uri}' does not exist.",
            )

        stream_res = await self._object_storage.open_read_stream(bronze_uri)
        if stream_res.is_err:
            raise_for_domain_error(stream_res.unwrap_err())

        codec = StorageCodec.detect_from_uri(bronze_uri)
        limits = DecompressionLimits()
        hasher = hashlib.sha256()
        bronze_bytes_count = 0
        raw_stream = stream_res.unwrap()

        async def _hashing_stream() -> AsyncIterator[bytes]:
            nonlocal bronze_bytes_count
            async for chunk in raw_stream:
                hasher.update(chunk)
                bronze_bytes_count += len(chunk)
                yield chunk

        temp_binary: BinaryIO = await asyncio.to_thread(tempfile.TemporaryFile, "w+b")
        try:
            decomp_iter = StorageCodec.iter_decompress_stream(
                _hashing_stream(),
                codec,
                max_output_bytes=limits.max_output_bytes,
                max_compression_ratio=limits.max_compression_ratio,
            )
            async with contextlib.aclosing(decomp_iter):
                async for decomp_res in decomp_iter:
                    if decomp_res.is_err:
                        raise_for_domain_error(decomp_res.unwrap_err())
                    await asyncio.to_thread(temp_binary.write, decomp_res.unwrap())

            bronze_sha256 = hasher.hexdigest()
            vendor_raw = (
                original_batch.hes_vendor
                if original_batch is not None
                else (
                    str(cmd.payload_override.get("hes_vendor"))
                    if cmd.payload_override
                    and isinstance(cmd.payload_override.get("hes_vendor"), str)
                    else HesVendor.LANDIS_GYR.value
                )
            )
            endpoint_key = (
                original_batch.hes_endpoint_key if original_batch is not None else "replay-local"
            )
            replay_batch_id = generate_id(EnergyIdPrefix.BATCH_MANIFEST)
            ingest_ctx = BatchIngestContext(
                batch_id=replay_batch_id,
                hes_vendor=_parse_vendor_slug(vendor_raw),
                hes_endpoint_key=endpoint_key,
                source_filename=bronze_uri.rsplit("/", 1)[-1],
                correlation_id=cmd.correlation_id,
                partition_date_utc=now_utc,
                original_batch_id=original_batch.id
                if original_batch is not None
                else cmd.target_id,
            )

            parser_res = self._parser_registry.resolve(ingest_ctx.hes_vendor)
            if parser_res.is_err:
                raise_for_domain_error(parser_res.unwrap_err())
            parser = parser_res.unwrap()

            await asyncio.to_thread(temp_binary.seek, 0)
            stream_parse_res = await asyncio.to_thread(parser.parse_stream, temp_binary, ingest_ctx)
            if stream_parse_res.is_err:
                raise_for_domain_error(stream_parse_res.unwrap_err())

            def _drain() -> pa.Table:
                batches = list(stream_parse_res.unwrap())
                return (
                    pa.Table.from_batches(batches, schema=RAW_PARSED_SCHEMA)
                    if batches
                    else empty_table(RAW_PARSED_SCHEMA)
                )

            try:
                raw_table = await asyncio.to_thread(_drain)
            except StreamPayloadLimitExceededError as exc:
                raise_for_domain_error(
                    PayloadTooLargeError(
                        code="STREAM_PAYLOAD_LIMIT_EXCEEDED",
                        message=str(exc),
                        remediation_hint=(
                            "Split the oversized Bronze payload or inspect streaming parser limits."
                        ),
                    )
                )
        finally:
            with contextlib.suppress(OSError):
                await asyncio.to_thread(temp_binary.close)

        serials = await asyncio.to_thread(_extract_unique_serials, raw_table)
        assets_res = await _RepositoryMeterAssetSnapshot(self._meter_asset_repo).load_assets_table(
            meter_serials=serials
        )
        if assets_res.is_err:
            raise_for_domain_error(assets_res.unwrap_err())

        vee_res = await asyncio.to_thread(
            self._pre_vee_engine.evaluate,
            raw_table,
            context=ingest_ctx,
            bronze_uri=bronze_uri,
            meter_assets=assets_res.unwrap(),
            now_utc=now_utc,
        )
        if vee_res.is_err:
            raise_for_domain_error(vee_res.unwrap_err())
        pre_vee = vee_res.unwrap()

        q_res = await self._silver_sink.write_quarantine(pre_vee.quarantine_table, ingest_ctx)
        if q_res.is_err:
            raise_for_domain_error(q_res.unwrap_err())
        quarantine_uri = q_res.unwrap()

        s_res = await self._silver_sink.write_silver(pre_vee.silver_table, ingest_ctx)
        if s_res.is_err:
            raise_for_domain_error(s_res.unwrap_err())
        silver_receipt = s_res.unwrap()

        if self._batch_manifest_repo is not None:
            replay_sha = hashlib.sha256(
                f"{bronze_sha256}:replay:{replay_batch_id}".encode()
            ).hexdigest()
            init_res = BatchManifest.received(
                batch_id=replay_batch_id,
                hes_vendor=vendor_raw.strip().lower(),
                hes_endpoint_key=endpoint_key,
                bronze_uri=bronze_uri,
                bronze_sha256=replay_sha,
                bronze_bytes=bronze_bytes_count,
                raw_row_count=pre_vee.counts.raw_row_count,
                received_at_utc=now_utc,
                correlation_id=cmd.correlation_id,
            )
            if init_res.is_ok:
                proc_res = init_res.unwrap().mark_processing()
                if proc_res.is_ok:
                    norm_res = proc_res.unwrap().mark_normalized(
                        silver_uri=silver_receipt.silver_uri,
                        quarantine_uri=quarantine_uri,
                        valid_row_count=pre_vee.counts.valid_row_count,
                        quarantined_row_count=pre_vee.counts.quarantined_row_count,
                        duplicate_row_count=pre_vee.counts.duplicate_row_count,
                        normalized_at_utc=now_utc,
                    )
                    if norm_res.is_ok:
                        saved = await self._batch_manifest_repo.save(norm_res.unwrap())
                        if saved.is_err:
                            logger.error(
                                "bronze_replay_child_manifest_save_failed",
                                batch_id=replay_batch_id,
                                error_code=saved.unwrap_err().code,
                                error_message=scrub_string_value(saved.unwrap_err().message),
                            )

        detail = (
            f"Reprocessed Bronze '{bronze_uri}' into batch '{replay_batch_id}': "
            f"{pre_vee.counts.valid_row_count} valid -> Silver, "
            f"{pre_vee.counts.quarantined_row_count} quarantined, "
            f"{pre_vee.counts.duplicate_row_count} duplicate"
        )
        return ReplayWorkflowOutcomeDto(
            replay_kind=ReplayKind.BRONZE_REPLAY.value,
            target_id=cmd.target_id,
            status="COMPLETED",
            detail=detail,
            output_artifact_uri=silver_receipt.silver_uri or quarantine_uri,
            promoted_row_count=pre_vee.counts.valid_row_count,
        )

    async def _execute_quarantine_reprocess(
        self, cmd: ReplayWorkflowInput
    ) -> ReplayWorkflowOutcomeDto:
        now_utc = self._clock()
        original_batch: BatchManifest | None = None
        if self._batch_manifest_repo is not None:
            original_batch = await self._batch_manifest_repo.get_by_id(cmd.target_id)

        quarantine_uri = cmd.artifact_uri or (
            original_batch.quarantine_uri if original_batch is not None else None
        )
        if not quarantine_uri or not quarantine_uri.strip():
            raise_temporal_non_retryable_error(
                code="NO_QUARANTINE_ARTIFACT",
                message=f"No Quarantine Parquet URI found for target '{cmd.target_id}'.",
            )
        quarantine_uri = quarantine_uri.strip()

        exists_res = await self._object_storage.exists(quarantine_uri)
        if exists_res.is_err:
            raise_for_domain_error(exists_res.unwrap_err())
        if not exists_res.unwrap():
            raise_temporal_non_retryable_error(
                code="REPLAY_ARTIFACT_NOT_FOUND",
                message=f"Object Storage artifact '{quarantine_uri}' does not exist.",
            )

        effective_quarantine_uri = quarantine_uri
        schema_policy = SchemaErrorPolicy.PRESERVE_SCHEMA_ERRORS
        reprocess_batch_id = generate_id(EnergyIdPrefix.BATCH_MANIFEST)

        if cmd.payload_override:
            raw_q_res = await self._object_storage.get_bytes(quarantine_uri)
            if raw_q_res.is_err:
                raise_for_domain_error(raw_q_res.unwrap_err())
            decoded_res = await asyncio.to_thread(parquet_bytes_to_table, raw_q_res.unwrap())
            if decoded_res.is_err:
                raise_for_domain_error(decoded_res.unwrap_err())
            override_res = await asyncio.to_thread(
                _apply_quarantine_overrides,
                decoded_res.unwrap(),
                cmd.payload_override,
            )
            if override_res.is_err:
                raise_for_domain_error(override_res.unwrap_err())
            edited_table, was_edited = override_res.unwrap()
            if was_edited:
                schema_policy = SchemaErrorPolicy.RECHECK_SCHEMA_ERRORS
                edited_bytes = await asyncio.to_thread(table_to_parquet_bytes, edited_table)
                key_res = self._object_storage.build_partitioned_key(
                    layer=StorageLayer.QUARANTINE,
                    stream_name="replays",
                    batch_id=f"{reprocess_batch_id}_edited",
                    extension="parquet",
                    partition_date_utc=now_utc,
                )
                if key_res.is_err:
                    raise_for_domain_error(key_res.unwrap_err())
                put_res = await self._object_storage.put_bytes(
                    key_res.unwrap(),
                    edited_bytes,
                    content_type="application/vnd.apache.parquet",
                )
                if put_res.is_err:
                    raise_for_domain_error(put_res.unwrap_err())
                effective_quarantine_uri = put_res.unwrap()

        vendor_raw = (
            original_batch.hes_vendor if original_batch is not None else HesVendor.LANDIS_GYR.value
        )
        endpoint_key = (
            original_batch.hes_endpoint_key if original_batch is not None else "replay-local"
        )
        coordinator = ReprocessQuarantineCoordinator(
            storage=self._object_storage,
            pre_vee_engine=self._pre_vee_engine,
            silver_sink=self._silver_sink,
            manifest_repo=self._batch_manifest_repo,
        )
        reprocess_res = await coordinator.commit(
            ReprocessQuarantineCommand(
                quarantine_uri=effective_quarantine_uri,
                context=BatchIngestContext(
                    batch_id=cmd.target_id,
                    hes_vendor=_parse_vendor_slug(vendor_raw),
                    hes_endpoint_key=endpoint_key,
                    source_filename=effective_quarantine_uri.rsplit("/", 1)[-1],
                    correlation_id=cmd.correlation_id,
                    partition_date_utc=now_utc,
                    original_batch_id=cmd.target_id,
                ),
                meter_assets=_RepositoryMeterAssetSnapshot(self._meter_asset_repo),
                mode=ReprocessMode.COMMIT,
                schema_error_policy=schema_policy,
                reprocess_batch_id=reprocess_batch_id,
            ),
            now_utc=now_utc,
        )
        if reprocess_res.is_err:
            raise_for_domain_error(reprocess_res.unwrap_err())
        result = reprocess_res.unwrap()
        output_uri = (
            result.silver_receipt.silver_uri
            if result.silver_receipt is not None and result.silver_receipt.silver_uri is not None
            else result.remaining_quarantine_uri
        )
        detail = (
            f"Quarantine reprocess complete for '{cmd.target_id}': "
            f"{result.diff.would_promote_to_silver} promoted to Silver, "
            f"{result.diff.would_remain_quarantined} remaining quarantined"
        )
        return ReplayWorkflowOutcomeDto(
            replay_kind=ReplayKind.QUARANTINE_REPROCESS.value,
            target_id=cmd.target_id,
            status="COMPLETED",
            detail=detail,
            output_artifact_uri=output_uri,
            promoted_row_count=result.diff.would_promote_to_silver,
        )

    async def _replay_mdm_delivery_entry(
        self,
        entry: DeliveryLedgerEntry,
        cmd: ReplayWorkflowInput,
        *,
        mdm_registry: MdmEgressRegistry,
    ) -> ReplayWorkflowOutcomeDto:
        mdm_res = mdm_registry.resolve(entry.target_system)
        if mdm_res.is_err:
            raise_for_domain_error(mdm_res.unwrap_err())
        adapter = mdm_res.unwrap()

        artifact_uri = cmd.artifact_uri or entry.outbound_payload_uri
        if artifact_uri and not cmd.payload_override:
            blob_res = await self._object_storage.get_bytes(artifact_uri)
            if blob_res.is_err:
                raise_for_domain_error(blob_res.unwrap_err())
            payload_bytes = blob_res.unwrap()
        else:
            merged_body = _merge_json_override(entry.request_payload_json, cmd.payload_override)
            payload_bytes = json.dumps(merged_body, sort_keys=True, separators=(",", ":")).encode(
                "utf-8"
            )

        payload_sha256 = hashlib.sha256(payload_bytes).hexdigest()
        reuse_key = payload_sha256 == entry.payload_sha256 and not cmd.payload_override
        replay_suffix = cmd.trace_id or generate_id(REPLAY_ID_PREFIX)
        idempotency_key = (
            entry.idempotency_key
            if reuse_key
            else f"{entry.idempotency_key}:replay:{replay_suffix}"[:256]
        )
        source_batch: BatchManifest | None = (
            await self._batch_manifest_repo.get_by_id(entry.source_ref_id)
            if self._batch_manifest_repo is not None
            else None
        )
        metadata = BatchDeliveryMetadata(
            batch_id=entry.source_ref_id,
            hes_vendor=source_batch.hes_vendor if source_batch is not None else entry.target_system,
            record_count=entry.record_count,
            payload_sha256=payload_sha256,
            correlation_id=cmd.correlation_id or entry.correlation_id,
            silver_uri=artifact_uri,
        )
        deliver_res = await adapter.deliver_silver_batch(
            payload_bytes=payload_bytes,
            idempotency_key=idempotency_key,
            metadata=metadata,
        )
        if deliver_res.is_err and isinstance(
            deliver_res.unwrap_err(), IdempotencyPayloadMismatchError
        ):
            deliver_res = await adapter.deliver_silver_batch(
                payload_bytes=payload_bytes,
                idempotency_key=f"{entry.idempotency_key}:replay:{replay_suffix}"[:256],
                metadata=metadata,
            )
        if deliver_res.is_err:
            raise_for_domain_error(deliver_res.unwrap_err())
        receipt = deliver_res.unwrap()
        return ReplayWorkflowOutcomeDto(
            replay_kind=ReplayKind.DELIVERY_REPLAY.value,
            target_id=cmd.target_id,
            status="COMPLETED",
            detail=(
                f"Delivered replay to '{entry.target_system}' "
                f"(ledger={receipt.delivery_ledger_id}, ack={receipt.external_ack_id or 'none'})"
            ),
            output_artifact_uri=artifact_uri,
            delivery_ledger_id=receipt.delivery_ledger_id,
            external_ack_id=receipt.external_ack_id,
            promoted_row_count=entry.record_count,
        )

    async def _replay_erp_delivery_entry(
        self,
        entry: DeliveryLedgerEntry,
        cmd: ReplayWorkflowInput,
        *,
        erp_registry: ErpConnectorRegistry,
    ) -> ReplayWorkflowOutcomeDto:
        erp_res = erp_registry.resolve(entry.target_system)
        if erp_res.is_err:
            raise_for_domain_error(erp_res.unwrap_err())
        connector = erp_res.unwrap()

        replay_suffix = cmd.trace_id or generate_id(REPLAY_ID_PREFIX)
        primary_key = (
            f"{entry.idempotency_key}:replay:{replay_suffix}"[:256]
            if cmd.payload_override
            else entry.idempotency_key
        )
        fallback_key = f"{entry.idempotency_key}:replay:{replay_suffix}"[:256]

        if entry.source_ref_type == DeliverySourceRefType.SERVICE_ORDER:
            if self._service_order_repo is None:
                raise_temporal_non_retryable_error(
                    code="SERVICE_ORDER_REPO_UNAVAILABLE",
                    message="ServiceOrderRepositoryPort is required to replay SERVICE_ORDER deliveries.",
                )
            order = await self._service_order_repo.get_by_id(entry.source_ref_id)
            if order is None:
                raise_temporal_non_retryable_error(
                    code="ENTITY_NOT_FOUND",
                    message=f"ServiceOrder '{entry.source_ref_id}' not found for delivery replay.",
                )
            if cmd.payload_override:
                order = replace(
                    order, payload=_merge_json_override(dict(order.payload), cmd.payload_override)
                )
            sync_res = await connector.sync_service_order(order, idempotency_key=primary_key)
            if sync_res.is_err and isinstance(
                sync_res.unwrap_err(), IdempotencyPayloadMismatchError
            ):
                sync_res = await connector.sync_service_order(order, idempotency_key=fallback_key)
        elif entry.source_ref_type == DeliverySourceRefType.WORK_ORDER:
            if self._work_order_repo is None:
                raise_temporal_non_retryable_error(
                    code="WORK_ORDER_REPO_UNAVAILABLE",
                    message="WorkOrderRepositoryPort is required to replay WORK_ORDER deliveries.",
                )
            work_order = await self._work_order_repo.get_by_id(entry.source_ref_id)
            if work_order is None:
                raise_temporal_non_retryable_error(
                    code="ENTITY_NOT_FOUND",
                    message=f"WorkOrder '{entry.source_ref_id}' not found for delivery replay.",
                )
            if cmd.payload_override:
                work_order = replace(
                    work_order,
                    payload=_merge_json_override(dict(work_order.payload), cmd.payload_override),
                )
            sync_res = await connector.sync_work_order(work_order, idempotency_key=primary_key)
            if sync_res.is_err and isinstance(
                sync_res.unwrap_err(), IdempotencyPayloadMismatchError
            ):
                sync_res = await connector.sync_work_order(work_order, idempotency_key=fallback_key)
        elif entry.source_ref_type == DeliverySourceRefType.METER_ASSET:
            if self._meter_asset_repo is None:
                raise_temporal_non_retryable_error(
                    code="METER_ASSET_REPO_UNAVAILABLE",
                    message="MeterAssetRepositoryPort is required to replay METER_ASSET deliveries.",
                )
            asset = await self._meter_asset_repo.get_current_by_serial(entry.source_ref_id)
            if asset is None:
                raise_temporal_non_retryable_error(
                    code="ENTITY_NOT_FOUND",
                    message=f"MeterAsset '{entry.source_ref_id}' not found for delivery replay.",
                )
            hes_binding = (
                await self._hes_binding_repo.get_by_serial(asset.meter_serial)
                if self._hes_binding_repo is not None
                else None
            )
            sync_res = await connector.sync_meter_asset(
                asset, idempotency_key=primary_key, hes_binding=hes_binding
            )
            if sync_res.is_err and isinstance(
                sync_res.unwrap_err(), IdempotencyPayloadMismatchError
            ):
                sync_res = await connector.sync_meter_asset(
                    asset, idempotency_key=fallback_key, hes_binding=hes_binding
                )
        else:
            raise_temporal_non_retryable_error(
                code="UNSUPPORTED_ERP_REPLAY_ENTITY",
                message=(
                    f"ERP delivery replay does not support source_ref_type "
                    f"'{entry.source_ref_type}'."
                ),
            )

        if sync_res.is_err:
            raise_for_domain_error(sync_res.unwrap_err())
        erp_outcome = sync_res.unwrap()
        delivery_ledger_id = (
            erp_outcome.delivery_receipt.delivery_ledger_id
            if erp_outcome.delivery_receipt is not None
            else None
        )
        return ReplayWorkflowOutcomeDto(
            replay_kind=ReplayKind.DELIVERY_REPLAY.value,
            target_id=cmd.target_id,
            status="COMPLETED",
            detail=(
                f"Re-delivered {entry.source_ref_type} '{entry.source_ref_id}' to "
                f"'{entry.target_system}' (ack={erp_outcome.external_entity_id})"
            ),
            delivery_ledger_id=delivery_ledger_id,
            external_ack_id=erp_outcome.external_entity_id,
            promoted_row_count=entry.record_count,
        )

    async def _execute_delivery_replay(self, cmd: ReplayWorkflowInput) -> ReplayWorkflowOutcomeDto:
        if self._delivery_ledger_repo is not None:
            entry = await self._delivery_ledger_repo.get_by_id(cmd.target_id)
            if entry is not None:
                if entry.status is DeliveryStatus.DELIVERED:
                    raise_temporal_non_retryable_error(
                        code="DELIVERY_ALREADY_FINALIZED",
                        message=f"Delivery '{entry.id}' is already DELIVERED and cannot be replayed.",
                    )
                if (
                    self._mdm_registry is not None
                    and self._mdm_registry.resolve(entry.target_system).is_ok
                ):
                    return await self._replay_mdm_delivery_entry(
                        entry, cmd, mdm_registry=self._mdm_registry
                    )
                if (
                    self._erp_registry is not None
                    and self._erp_registry.resolve(entry.target_system).is_ok
                ):
                    return await self._replay_erp_delivery_entry(
                        entry, cmd, erp_registry=self._erp_registry
                    )
                raise_temporal_non_retryable_error(
                    code="CONNECTOR_NOT_REGISTERED",
                    message=(
                        f"No MDM or ERP connector is registered for target_system "
                        f"'{entry.target_system}'."
                    ),
                )

        # Fallback: target_id refers to a BatchManifest whose Silver Parquet should be delivered to MDM.
        batch: BatchManifest | None = None
        if self._batch_manifest_repo is not None:
            batch = await self._batch_manifest_repo.get_by_id(cmd.target_id)
        silver_uri = cmd.artifact_uri or (batch.silver_uri if batch is not None else None)
        if not silver_uri or not silver_uri.strip():
            raise_temporal_non_retryable_error(
                code="SILVER_ARTIFACT_MISSING",
                message=f"No Silver artifact URI or DeliveryLedgerEntry found for '{cmd.target_id}'.",
            )
        silver_uri = silver_uri.strip()
        blob_res = await self._object_storage.get_bytes(silver_uri)
        if blob_res.is_err:
            raise_for_domain_error(blob_res.unwrap_err())
        payload_bytes = blob_res.unwrap()

        target_system = TargetSystem.ORACLE_MDM.value
        if cmd.payload_override and isinstance(cmd.payload_override.get("target_system"), str):
            candidate = str(cmd.payload_override["target_system"]).strip().lower()
            if candidate:
                target_system = candidate

        if self._mdm_registry is None:
            raise_temporal_non_retryable_error(
                code="MDM_REGISTRY_UNAVAILABLE",
                message="MdmEgressRegistry is not configured on ReplayActivities.",
            )
        mdm_res = self._mdm_registry.resolve(target_system)
        if mdm_res.is_err:
            raise_for_domain_error(mdm_res.unwrap_err())
        adapter = mdm_res.unwrap()

        replay_suffix = cmd.trace_id or generate_id(REPLAY_ID_PREFIX)
        metadata = BatchDeliveryMetadata(
            batch_id=batch.id if batch is not None else cmd.target_id,
            hes_vendor=batch.hes_vendor if batch is not None else target_system,
            record_count=batch.valid_row_count if batch is not None else 0,
            payload_sha256=hashlib.sha256(payload_bytes).hexdigest(),
            correlation_id=cmd.correlation_id,
            silver_uri=silver_uri,
        )
        deliver_res = await adapter.deliver_silver_batch(
            payload_bytes=payload_bytes,
            idempotency_key=f"replay:silver:{cmd.target_id}:{replay_suffix}"[:256],
            metadata=metadata,
        )
        if deliver_res.is_err:
            raise_for_domain_error(deliver_res.unwrap_err())
        receipt = deliver_res.unwrap()

        if (
            batch is not None
            and batch.status is BatchStatus.NORMALIZED
            and self._batch_manifest_repo is not None
        ):
            delivered_res = batch.mark_delivered()
            if delivered_res.is_ok:
                save_res = await self._batch_manifest_repo.save(delivered_res.unwrap())
                if save_res.is_err:
                    logger.error(
                        "replay_manifest_status_save_failed",
                        batch_id=batch.id,
                        error_code=save_res.unwrap_err().code,
                        error_message=scrub_string_value(save_res.unwrap_err().message),
                    )

        return ReplayWorkflowOutcomeDto(
            replay_kind=ReplayKind.DELIVERY_REPLAY.value,
            target_id=cmd.target_id,
            status="COMPLETED",
            detail=(
                f"Delivered Silver batch '{cmd.target_id}' to '{target_system}' "
                f"(ledger={receipt.delivery_ledger_id}, ack={receipt.external_ack_id or 'none'})"
            ),
            output_artifact_uri=silver_uri,
            delivery_ledger_id=receipt.delivery_ledger_id,
            external_ack_id=receipt.external_ack_id,
            promoted_row_count=metadata.record_count,
        )
