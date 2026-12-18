"""Unit tests for lakehouse/OLAP sinks, DuckDB query adapter, and crash-safe AMI pipelines."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import BinaryIO

import obstore.exceptions as obstore_exc
import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from energy.entities.models import (
    BatchManifest,
    BatchStatus,
    HesVendor,
    MeterAssetVeeSnapshot,
    ProfileType,
    QuarantineReasonCode,
)
from energy.logic.vee.engine_rules import PolarsPreVeeEngine
from energy.logic.vee.pipeline import (
    InMemoryMeterAssetSnapshot,
    ProcessBronzeBatchCommand,
    ProcessBronzeBatchCoordinator,
    ReprocessMode,
    ReprocessQuarantineCommand,
    ReprocessQuarantineCoordinator,
    SchemaErrorPolicy,
)
from energy.logic.vee.ports import (
    BatchIngestContext,
    QuarantineQueryFilter,
    SilverQueryFilter,
)
from energy.logic.vee.registry import VendorParserRegistry
from energy.logic.vee.schemas import (
    arrow_ipc_stream_to_table,
    table_to_parquet_bytes,
)
from energy.logic.vee.sinks import (
    ClickHouseSilverSink,
    CompositeSilverSink,
    DuckDbSilverQueryAdapter,
    IcebergRestConfig,
    IcebergRestSilverSink,
    ParquetSilverSink,
)
from energy.normalizers.parsers import default_vendor_parser_registry
from seedwork import ConflictError, DomainError, Result, TransientError
from storage import (
    CompressionCodec,
    StorageLayer,
)
from storage.adapters import ObstoreObjectStorage
from storage.codecs import StorageCodec


class _InMemoryManifestRepo:
    def __init__(self) -> None:
        self.by_id: dict[str, BatchManifest] = {}
        self.by_sha: dict[str, BatchManifest] = {}

    async def get_by_id(self, batch_id: str) -> BatchManifest | None:
        return self.by_id.get(batch_id)

    async def get_by_bronze_sha256(self, bronze_sha256: str) -> BatchManifest | None:
        return self.by_sha.get(bronze_sha256)

    async def save(self, manifest: BatchManifest) -> Result[BatchManifest, DomainError]:
        existing = self.by_id.get(manifest.id)
        if existing is not None and existing.bronze_sha256 != manifest.bronze_sha256:
            return Result.fail(
                ConflictError(
                    code="BATCH_ID_CONFLICT",
                    message="Batch ID already exists with different SHA-256.",
                    remediation_hint="Use a unique batch_id.",
                )
            )
        self.by_id[manifest.id] = manifest
        self.by_sha[manifest.bronze_sha256] = manifest
        return Result.ok(manifest)


class _RecordingArrowTransport:
    def __init__(self, *, fail_times: int = 0) -> None:
        self.calls: list[tuple[str, bytes, str | None]] = []
        self._fail_times = fail_times

    async def insert_arrow_stream(
        self,
        table: str,
        arrow_ipc_bytes: bytes,
        *,
        dedup_token: str | None = None,
    ) -> Result[None, DomainError]:
        if self._fail_times > 0:
            self._fail_times -= 1
            return Result.fail(
                TransientError(
                    code="CLICKHOUSE_INSERT_FAILED",
                    message="clickhouse transient error",
                )
            )
        self.calls.append((table, arrow_ipc_bytes, dedup_token))
        return Result.ok(None)


class _CrashingParser:
    @property
    def vendor_key(self) -> str:
        return HesVendor.ZONOS.value

    def parse_stream(
        self,
        stream: BinaryIO,
        context: BatchIngestContext,
        *,
        chunk_size: int = 50_000,
    ) -> Result[Iterator[pa.RecordBatch], DomainError]:
        _ = (stream, context, chunk_size)

        def _boom() -> Iterator[pa.RecordBatch]:
            raise RuntimeError("simulated parser crash")
            yield  # pragma: no cover

        return Result.ok(_boom())


class _TrackingAssetSnapshot:
    def __init__(self, assets: list[MeterAssetVeeSnapshot]) -> None:
        self._inner = InMemoryMeterAssetSnapshot(assets)
        self.requested_serial_sets: list[frozenset[str] | None] = []

    async def load_assets_table(
        self,
        meter_serials: frozenset[str] | None = None,
    ) -> Result[pa.Table, DomainError]:
        self.requested_serial_sets.append(meter_serials)
        return await self._inner.load_assets_table(meter_serials=meter_serials)


def _asset(serial: str, *, multiplier: Decimal = Decimal("1")) -> MeterAssetVeeSnapshot:
    return MeterAssetVeeSnapshot(
        meter_serial=serial,
        effective_from_utc=datetime(2026, 1, 1, tzinfo=UTC),
        effective_to_utc=None,
        iana_timezone="Asia/Kolkata",
        multiplier=multiplier,
        register_digits=5,
        is_solar_bidirectional=False,
        service_point_code=f"SP-{serial}",
        feeder_id="FDR-01",
    )


def _zonos_sample_bytes() -> bytes:
    payload = [
        {
            "success": True,
            "value": [
                {
                    "capturedAt": "2026-10-31T23:59:59+05:30",
                    "readingReason": 1,
                    "statusWord": 0,
                    "dataSource": 1,
                    "revision": 0,
                    "meteredValues": [
                        {
                            "registerId": "1-0:1.8.0*255",
                            "value": 100.5,
                            "unit": "kWh",
                            "measuredAt": "2026-10-31T23:59:59+05:30",
                        },
                        {
                            "registerId": "1-0:1.6.0*255",
                            "value": 6.25,
                            "unit": "kW",
                            "measuredAt": "2026-10-18T20:15:00+05:30",
                        },
                    ],
                    "tags": {"meterSerial": "MTR-KNOWN"},
                },
                {
                    "capturedAt": "2026-10-31T23:59:59+05:30",
                    "readingReason": 1,
                    "statusWord": 0,
                    "dataSource": 1,
                    "revision": 0,
                    "meteredValues": [
                        {
                            "registerId": "1-0:1.8.0*255",
                            "value": 44.0,
                            "unit": "kWh",
                            "measuredAt": "2026-10-31T23:59:59+05:30",
                        }
                    ],
                    "tags": {"meterSerial": "MTR-MISSING"},
                },
            ],
        }
    ]
    return json.dumps(payload, indent=2).encode("utf-8")


@pytest.mark.unit
async def test_process_bronze_batch_commits_zero_loss_manifest_with_chunked_clickhouse() -> None:
    storage = ObstoreObjectStorage.in_memory()
    bronze_uri = (
        await storage.put_partitioned(
            layer=StorageLayer.BRONZE,
            stream_name="zonos",
            batch_id="ig_bat_e2e_1",
            data=_zonos_sample_bytes(),
            extension="json",
            compression=CompressionCodec.ZSTD,
        )
    ).unwrap()

    manifest_repo = _InMemoryManifestRepo()
    parquet_sink = ParquetSilverSink(storage)
    ch_transport = _RecordingArrowTransport()
    ch_sink = ClickHouseSilverSink(ch_transport, table_name="ami_silver_readings", chunk_rows=1)
    composite_sink = CompositeSilverSink(parquet_sink, ch_sink, cleanup_storage=storage)

    coordinator = ProcessBronzeBatchCoordinator(
        storage=storage,
        parser_registry=default_vendor_parser_registry(),
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=composite_sink,
        manifest_repo=manifest_repo,
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_e2e_1",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="zonos_oct.json.zst",
        default_profile_type=ProfileType.MONTHLY_BILLING,
    )
    snapshot = _TrackingAssetSnapshot([_asset("MTR-KNOWN", multiplier=Decimal("2"))])

    result = (
        await coordinator.execute(
            ProcessBronzeBatchCommand(
                bronze_uri=bronze_uri,
                context=ctx,
                meter_assets=snapshot,
            )
        )
    ).unwrap()

    assert result.was_idempotent_replay is False
    assert result.manifest.status is BatchStatus.NORMALIZED
    assert result.manifest.is_zero_loss_balanced is True
    assert result.manifest.raw_row_count == 3
    assert result.manifest.valid_row_count == 2
    assert result.manifest.quarantined_row_count == 1
    # Verify batch-scoped meter asset lookup passed exact batch serials!
    assert snapshot.requested_serial_sets == [frozenset({"MTR-KNOWN", "MTR-MISSING"})]
    # Verify chunked ClickHouse IPC sent 2 chunks with deterministic dedup_token
    assert len(ch_transport.calls) == 2
    assert ch_transport.calls[0][2] == "ig_bat_e2e_1:0"
    assert ch_transport.calls[1][2] == "ig_bat_e2e_1:1"
    assert arrow_ipc_stream_to_table(ch_transport.calls[0][1]).unwrap().num_rows == 1

    # Idempotent replay hit on duplicate Bronze SHA-256
    replay = (
        await coordinator.execute(
            ProcessBronzeBatchCommand(
                bronze_uri=bronze_uri,
                context=ctx,
                meter_assets=snapshot,
            )
        )
    ).unwrap()
    assert replay.was_idempotent_replay is True
    assert len(ch_transport.calls) == 2


@pytest.mark.unit
async def test_process_bronze_batch_marks_failed_on_sink_error_recovers_on_retry() -> None:
    storage = ObstoreObjectStorage.in_memory()
    bronze_uri = (
        await storage.put_bytes("bronze/zonos/2026-10-31/retry.json", _zonos_sample_bytes())
    ).unwrap()
    manifest_repo = _InMemoryManifestRepo()
    ch_transport = _RecordingArrowTransport(fail_times=1)
    composite = CompositeSilverSink(
        ParquetSilverSink(storage),
        ClickHouseSilverSink(ch_transport),
        cleanup_storage=storage,
    )
    coordinator = ProcessBronzeBatchCoordinator(
        storage=storage,
        parser_registry=default_vendor_parser_registry(),
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=composite,
        manifest_repo=manifest_repo,
    )
    ctx1 = BatchIngestContext(
        batch_id="ig_bat_retry_orig",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="retry.json",
    )

    failed = await coordinator.execute(
        ProcessBronzeBatchCommand(
            bronze_uri=bronze_uri,
            context=ctx1,
            meter_assets=[_asset("MTR-KNOWN")],
        )
    )
    assert failed.is_err
    assert failed.unwrap_err().code == "CLICKHOUSE_INSERT_FAILED"
    assert failed.unwrap_err().retryable is True
    stored_failed = await manifest_repo.get_by_id("ig_bat_retry_orig")
    assert stored_failed is not None
    assert stored_failed.status is BatchStatus.FAILED
    assert (await storage.iter_keys("silver")).unwrap() == ()

    ctx2 = BatchIngestContext(
        batch_id="ig_bat_retry_new_attempt",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="retry.json",
    )
    recovered = (
        await coordinator.execute(
            ProcessBronzeBatchCommand(
                bronze_uri=bronze_uri,
                context=ctx2,
                meter_assets=[_asset("MTR-KNOWN")],
            )
        )
    ).unwrap()
    assert recovered.manifest.id == "ig_bat_retry_orig"
    assert recovered.manifest.status is BatchStatus.NORMALIZED
    assert recovered.manifest.is_zero_loss_balanced is True


@pytest.mark.unit
async def test_process_bronze_batch_marks_failed_on_unexpected_parser_exception() -> None:
    """Regression for BLOCKER B10: post-claim unexpected exception must never leave PROCESSING wedged."""
    storage = ObstoreObjectStorage.in_memory()
    bronze_uri = (
        await storage.put_bytes("bronze/zonos/2026-10-31/crash.json", _zonos_sample_bytes())
    ).unwrap()
    manifest_repo = _InMemoryManifestRepo()
    coordinator = ProcessBronzeBatchCoordinator(
        storage=storage,
        parser_registry=VendorParserRegistry((_CrashingParser(),)),
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=ParquetSilverSink(storage),
        manifest_repo=manifest_repo,
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_crash_b10",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="crash.json",
    )
    with pytest.raises(RuntimeError, match="simulated parser crash"):
        await coordinator.execute(
            ProcessBronzeBatchCommand(
                bronze_uri=bronze_uri,
                context=ctx,
                meter_assets=[_asset("MTR-KNOWN")],
            )
        )
    stored = await manifest_repo.get_by_id("ig_bat_crash_b10")
    assert stored is not None
    assert stored.status is BatchStatus.FAILED


@pytest.mark.unit
async def test_process_bronze_batch_allows_zero_valid_rows_with_null_silver_uri() -> None:
    storage = ObstoreObjectStorage.in_memory()
    bronze_uri = (
        await storage.put_bytes("bronze/zonos/2026-10-31/all_q.json", _zonos_sample_bytes())
    ).unwrap()
    coordinator = ProcessBronzeBatchCoordinator(
        storage=storage,
        parser_registry=default_vendor_parser_registry(),
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=ParquetSilverSink(storage),
        manifest_repo=_InMemoryManifestRepo(),
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_zero_valid",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="all_q.json",
    )
    outcome = (
        await coordinator.execute(
            ProcessBronzeBatchCommand(
                bronze_uri=bronze_uri,
                context=ctx,
                meter_assets=[],
            )
        )
    ).unwrap()
    assert outcome.manifest.valid_row_count == 0
    assert outcome.manifest.quarantined_row_count == 3
    assert outcome.manifest.silver_uri is None
    assert outcome.manifest.quarantine_uri is not None


@pytest.mark.unit
async def test_process_bronze_batch_enforces_decoded_memory_budget() -> None:
    storage = ObstoreObjectStorage.in_memory()
    bronze_uri = (
        await storage.put_bytes("bronze/zonos/2026-10-31/mem.json", _zonos_sample_bytes())
    ).unwrap()
    manifest_repo = _InMemoryManifestRepo()
    coordinator = ProcessBronzeBatchCoordinator(
        storage=storage,
        parser_registry=default_vendor_parser_registry(),
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=ParquetSilverSink(storage),
        manifest_repo=manifest_repo,
        max_decoded_table_bytes=16,
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_oom_guard",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="mem.json",
    )
    res = await coordinator.execute(
        ProcessBronzeBatchCommand(
            bronze_uri=bronze_uri,
            context=ctx,
            meter_assets=[_asset("MTR-KNOWN")],
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "BATCH_MEMORY_LIMIT_EXCEEDED"
    stored = await manifest_repo.get_by_id("ig_bat_oom_guard")
    assert stored is not None
    assert stored.status is BatchStatus.FAILED


@pytest.mark.unit
async def test_composite_sink_cleans_only_parquet_files_across_three_sinks() -> None:
    storage = ObstoreObjectStorage.in_memory()
    p1 = ParquetSilverSink(storage)
    ch_ok = ClickHouseSilverSink(_RecordingArrowTransport())
    ch_fail = ClickHouseSilverSink(_RecordingArrowTransport(fail_times=1))
    composite = CompositeSilverSink(p1, ch_ok, ch_fail, cleanup_storage=storage)

    ctx = BatchIngestContext(
        batch_id="ig_bat_comp3",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="c.json",
    )
    tbl = pa.table({"meter_serial": ["MTR-1"]})
    res = await composite.write_silver(tbl, ctx)
    assert res.is_err
    assert res.unwrap_err().code == "CLICKHOUSE_INSERT_FAILED"
    assert res.unwrap_err().retryable is True
    assert (await storage.iter_keys("silver")).unwrap() == ()


@pytest.mark.unit
async def test_clickhouse_sink_validates_table_name_rejects_missing_quarantine_sink() -> None:
    with pytest.raises(ValueError, match="table_name"):
        ClickHouseSilverSink(_RecordingArrowTransport(), table_name="bad; DROP TABLE x")

    sink = ClickHouseSilverSink(_RecordingArrowTransport())
    ctx = BatchIngestContext(
        batch_id="ig_bat_ch_q",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="zonos.json",
    )
    res = await sink.write_quarantine(pa.table({"row_index": [0]}), ctx)
    assert res.is_err
    assert res.unwrap_err().code == "QUARANTINE_STORAGE_UNCONFIGURED"


@pytest.mark.unit
async def test_duckdb_query_adapter_reads_compressed_zstd_gzip_snippets() -> None:
    storage = ObstoreObjectStorage.in_memory()
    bronze_uri = (
        await storage.put_partitioned(
            layer=StorageLayer.BRONZE,
            stream_name="zonos",
            batch_id="ig_bat_zst_snip",
            data=_zonos_sample_bytes(),
            extension="json",
            compression=CompressionCodec.ZSTD,
        )
    ).unwrap()
    coordinator = ProcessBronzeBatchCoordinator(
        storage=storage,
        parser_registry=default_vendor_parser_registry(),
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=ParquetSilverSink(storage),
        manifest_repo=_InMemoryManifestRepo(),
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_zst_snip",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="zonos.json.zst",
        default_profile_type=ProfileType.MONTHLY_BILLING,
    )
    outcome = (
        await coordinator.execute(
            ProcessBronzeBatchCommand(
                bronze_uri=bronze_uri,
                context=ctx,
                meter_assets=[_asset("MTR-KNOWN")],
            )
        )
    ).unwrap()

    adapter = DuckDbSilverQueryAdapter(storage)
    assert outcome.manifest.silver_uri is not None
    assert outcome.manifest.quarantine_uri is not None

    silver_rows = (
        await adapter.query_silver(
            (outcome.manifest.silver_uri,),
            SilverQueryFilter(
                meter_serial="MTR-KNOWN",
                obis_code="1-0:1.6.0*255",
                source_batch_id="ig_bat_zst_snip",
                measured_from_utc=datetime(2026, 10, 1, tzinfo=UTC),
                measured_to_utc=datetime(2026, 10, 31, tzinfo=UTC),
            ),
        )
    ).unwrap()
    assert silver_rows.num_rows == 1
    assert silver_rows.to_pylist()[0]["value"] == Decimal("6.250000")

    q_rows = (
        await adapter.query_quarantine(
            (outcome.manifest.quarantine_uri,),
            QuarantineQueryFilter(reason_code=QuarantineReasonCode.UNKNOWN_METER_ASSET.value),
        )
    ).unwrap()
    q_row = q_rows.to_pylist()[0]

    snippet = (
        await adapter.fetch_raw_bronze_snippet(
            bronze_uri=str(q_row["bronze_uri"]),
            raw_byte_offset=int(q_row["raw_byte_offset"]),
            raw_byte_length=int(q_row["raw_byte_length"]),
        )
    ).unwrap()
    assert json.loads(snippet)["tags"]["meterSerial"] == "MTR-MISSING"

    gz_uri = (
        await storage.put_partitioned(
            layer=StorageLayer.BRONZE,
            stream_name="zonos",
            batch_id="ig_bat_gz_snip",
            data=b'{"meter":"MTR-GZ"}',
            extension="json",
            compression=CompressionCodec.GZIP,
        )
    ).unwrap()
    gz_snippet = (
        await adapter.fetch_raw_bronze_snippet(
            bronze_uri=gz_uri,
            raw_byte_offset=0,
            raw_byte_length=18,
        )
    ).unwrap()
    assert gz_snippet == '{"meter":"MTR-GZ"}'


@pytest.mark.unit
async def test_duckdb_query_adapter_enforces_naive_timestamp_cumulative_byte_budget() -> None:
    storage = ObstoreObjectStorage.in_memory()
    adapter = DuckDbSilverQueryAdapter(storage, max_total_decoded_bytes=4096)

    assert (await adapter.query_silver((), SilverQueryFilter())).unwrap().num_rows == 0
    naive_res = await adapter.query_silver(
        ("silver/any.parquet",),
        SilverQueryFilter(measured_from_utc=datetime(2026, 10, 1, 0, 0)),
    )
    assert naive_res.is_err
    assert naive_res.unwrap_err().code == "NAIVE_TIMESTAMP"

    assert (
        await adapter.query_silver(("silver/missing.parquet",), SilverQueryFilter())
    ).unwrap_err().code == "PARQUET_OBJECT_NOT_FOUND"

    # Two small Parquet files whose combined uncompressed nbytes exceed 4096 bytes
    big_chunk = pa.table({"meter_serial": ["MTR-" + ("A" * 100) for _ in range(30)]})
    pq_bytes = table_to_parquet_bytes(big_chunk)
    u1 = (await storage.put_bytes("silver/p1.parquet", pq_bytes)).unwrap()
    u2 = (await storage.put_bytes("silver/p2.parquet", pq_bytes)).unwrap()
    budget_err = await adapter.query_silver((u1, u2), SilverQueryFilter())
    assert budget_err.is_err
    assert budget_err.unwrap_err().code == "PARQUET_BOMB_DETECTED"


@pytest.mark.unit
async def test_duckdb_query_adapter_reads_uncompressed_snippet_with_error_guards() -> None:
    storage = ObstoreObjectStorage.in_memory()
    adapter = DuckDbSilverQueryAdapter(storage)

    assert (
        await adapter.fetch_raw_bronze_snippet(
            bronze_uri="bronze/missing.json",
            raw_byte_offset=-1,
            raw_byte_length=10,
        )
    ).unwrap_err().code == "INVALID_BYTE_RANGE"
    assert (
        await adapter.fetch_raw_bronze_snippet(
            bronze_uri="bronze/missing.json",
            raw_byte_offset=0,
            raw_byte_length=10,
        )
    ).unwrap_err().code == "BRONZE_OBJECT_NOT_FOUND"

    uri = (await storage.put_bytes("bronze/raw.json", b'{"a":1,"b":2}')).unwrap()
    snippet = (
        await adapter.fetch_raw_bronze_snippet(
            bronze_uri=uri,
            raw_byte_offset=0,
            raw_byte_length=13,
        )
    ).unwrap()
    assert snippet == '{"a":1,"b":2}'


@pytest.mark.unit
async def test_reprocess_quarantine_preview_commit_idempotency() -> None:
    storage = ObstoreObjectStorage.in_memory()
    bronze_uri = (
        await storage.put_bytes("bronze/zonos/2026-10-31/b2.json", _zonos_sample_bytes())
    ).unwrap()
    manifest_repo = _InMemoryManifestRepo()
    sink = ParquetSilverSink(storage)
    ctx = BatchIngestContext(
        batch_id="ig_bat_rep_orig",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="zonos_oct.json",
        default_profile_type=ProfileType.MONTHLY_BILLING,
    )
    initial = (
        await ProcessBronzeBatchCoordinator(
            storage=storage,
            parser_registry=default_vendor_parser_registry(),
            pre_vee_engine=PolarsPreVeeEngine(),
            silver_sink=sink,
            manifest_repo=manifest_repo,
        ).execute(
            ProcessBronzeBatchCommand(
                bronze_uri=bronze_uri,
                context=ctx,
                meter_assets=[_asset("MTR-KNOWN")],
            )
        )
    ).unwrap()
    assert initial.manifest.quarantine_uri is not None

    reprocessor = ReprocessQuarantineCoordinator(
        storage=storage,
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=sink,
        manifest_repo=manifest_repo,
    )

    # Zero-promoted commit MUST NOT lock out a later commit once the meter asset is fixed!
    still_missing = (
        await reprocessor.commit(
            ReprocessQuarantineCommand(
                quarantine_uri=initial.manifest.quarantine_uri,
                context=ctx,
                meter_assets=[_asset("MTR-KNOWN")],
                mode=ReprocessMode.COMMIT,
            )
        )
    ).unwrap()
    assert still_missing.diff.would_promote_to_silver == 0
    assert still_missing.manifest is None

    fixed_assets = [_asset("MTR-KNOWN"), _asset("MTR-MISSING")]
    silver_keys_before = (await storage.iter_keys("silver")).unwrap()

    preview = (
        await reprocessor.preview(
            ReprocessQuarantineCommand(
                quarantine_uri=initial.manifest.quarantine_uri,
                context=ctx,
                meter_assets=fixed_assets,
            )
        )
    ).unwrap()
    assert preview.mode is ReprocessMode.DRY_RUN
    assert preview.diff.would_promote_to_silver == 1
    assert (await storage.iter_keys("silver")).unwrap() == silver_keys_before

    committed = (
        await reprocessor.commit(
            ReprocessQuarantineCommand(
                quarantine_uri=initial.manifest.quarantine_uri,
                context=ctx,
                meter_assets=fixed_assets,
                mode=ReprocessMode.COMMIT,
            )
        )
    ).unwrap()
    assert committed.manifest is not None
    assert committed.manifest.status is BatchStatus.NORMALIZED
    assert committed.pre_vee.silver_table.to_pylist()[0]["original_batch_id"] == "ig_bat_rep_orig"

    # Both commit AND preview detect prior idempotent promotion cleanly!
    second_commit = (
        await reprocessor.commit(
            ReprocessQuarantineCommand(
                quarantine_uri=initial.manifest.quarantine_uri,
                context=ctx,
                meter_assets=fixed_assets,
                mode=ReprocessMode.COMMIT,
            )
        )
    ).unwrap()
    assert second_commit.was_idempotent_replay is True

    second_preview = (
        await reprocessor.preview(
            ReprocessQuarantineCommand(
                quarantine_uri=initial.manifest.quarantine_uri,
                context=ctx,
                meter_assets=fixed_assets,
            )
        )
    ).unwrap()
    assert second_preview.was_idempotent_replay is True


@pytest.mark.unit
async def test_reprocess_quarantine_enforces_surgical_scope_schema_error_policy() -> None:
    storage = ObstoreObjectStorage.in_memory()
    q_table = pa.table(
        {
            "batch_id": ["b1", "b2", "b3"],
            "original_batch_id": ["orig_1", "orig_2", "orig_3"],
            "hes_vendor": ["zonos", "zonos", "zonos"],
            "hes_endpoint_key": ["z1", "z1", "z1"],
            "bronze_uri": [
                "memory://integrena/bronze/file_a.json",
                "memory://integrena/bronze/file_b.json",
                "memory://integrena/bronze/file_c.json",
            ],
            "row_index": pa.array([0, 1, 2], type=pa.int64()),
            "meter_serial": ["MTR-FIXED", "MTR-BADSCHEMA", "MTR-OTHER"],
            "service_point_id": [None, None, None],
            "profile_type": ["INTERVAL_LOAD", "INTERVAL_LOAD", "INTERVAL_LOAD"],
            "obis_code": ["1-0:1.8.0*255", "1-0:1.8.0*255", "1-0:1.8.0*255"],
            "raw_captured_at": [
                "2026-10-31T10:00:00Z",
                "2026-10-31T10:00:00Z",
                "2026-10-31T10:00:00Z",
            ],
            "raw_measured_at": [
                "2026-10-31T10:00:00Z",
                "2026-10-31T10:00:00Z",
                "2026-10-31T10:00:00Z",
            ],
            "interval_minutes": pa.array([15, 15, 15], type=pa.int32()),
            "raw_value": ["5.0", "5.0", "5.0"],
            "unit": ["kWh", "kWh", "kWh"],
            "revision": pa.array([0, 0, 0], type=pa.int32()),
            "status_word": pa.array([0, 0, 0], type=pa.int64()),
            "reading_reason": pa.array([1, 1, 1], type=pa.int32()),
            "data_source": pa.array([1, 1, 1], type=pa.int32()),
            "voltage_v": pa.array([240.0, 240.0, 240.0], type=pa.float64()),
            "vendor_quality_flag": ["VALIDATED", "VALIDATED", "VALIDATED"],
            "reason_code": [
                "UNKNOWN_METER_ASSET",
                "MALFORMED_RECORD_SCHEMA",
                "UNKNOWN_METER_ASSET",
            ],
            "reason_detail": ["missing", "corrupt syntax", "missing"],
            "remediation_hint": ["hint1", "hint2", "hint3"],
            "raw_byte_offset": pa.array([10, 20, 30], type=pa.int64()),
            "raw_byte_length": pa.array([30, 40, 50], type=pa.int32()),
            "quarantined_at_utc": pa.array(
                [
                    datetime(2026, 10, 31, tzinfo=UTC),
                    datetime(2026, 10, 31, tzinfo=UTC),
                    datetime(2026, 10, 31, tzinfo=UTC),
                ],
                type=pa.timestamp("us", tz="UTC"),
            ),
        }
    )
    q_uri = (
        await storage.put_bytes("quarantine/merged.parquet", table_to_parquet_bytes(q_table))
    ).unwrap()
    reprocessor = ReprocessQuarantineCoordinator(
        storage=storage,
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=ParquetSilverSink(storage),
        manifest_repo=_InMemoryManifestRepo(),
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_merged",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="z1",
        source_filename="merged.parquet",
    )
    assets = [_asset("MTR-FIXED"), _asset("MTR-BADSCHEMA"), _asset("MTR-OTHER")]

    # Surgical meter_serials filter evaluates only MTR-FIXED + MTR-BADSCHEMA (not MTR-OTHER)
    res = (
        await reprocessor.commit(
            ReprocessQuarantineCommand(
                quarantine_uri=q_uri,
                context=ctx,
                meter_assets=assets,
                mode=ReprocessMode.COMMIT,
                meter_serials=frozenset({"MTR-FIXED", "MTR-BADSCHEMA"}),
                schema_error_policy=SchemaErrorPolicy.PRESERVE_SCHEMA_ERRORS,
            )
        )
    ).unwrap()

    assert res.diff.total_quarantined_evaluated == 2
    assert res.diff.would_promote_to_silver == 1
    assert res.diff.would_remain_quarantined == 1
    assert res.pre_vee.silver_table.to_pylist()[0]["original_batch_id"] == "orig_1"
    rem_row = res.pre_vee.quarantine_table.to_pylist()[0]
    assert rem_row["bronze_uri"] == "memory://integrena/bronze/file_b.json"
    assert rem_row["original_batch_id"] == "orig_2"
    assert rem_row["reason_code"] == QuarantineReasonCode.MALFORMED_RECORD_SCHEMA.value

    # Explicit RECHECK_SCHEMA_ERRORS with reason_codes scope promotes MTR-BADSCHEMA
    rechecked = (
        await reprocessor.preview(
            ReprocessQuarantineCommand(
                quarantine_uri=q_uri,
                context=ctx,
                meter_assets=assets,
                reason_codes=frozenset({QuarantineReasonCode.MALFORMED_RECORD_SCHEMA}),
                schema_error_policy=SchemaErrorPolicy.RECHECK_SCHEMA_ERRORS,
            )
        )
    ).unwrap()
    assert rechecked.diff.total_quarantined_evaluated == 1
    assert rechecked.diff.would_promote_to_silver == 1


@pytest.mark.unit
async def test_reprocess_quarantine_rejects_malformed_parquet_schema() -> None:
    storage = ObstoreObjectStorage.in_memory()
    bad_uri = (
        await storage.put_bytes(
            "quarantine/wrong.parquet",
            table_to_parquet_bytes(pa.table({"unexpected_col": [1, 2]})),
        )
    ).unwrap()
    reprocessor = ReprocessQuarantineCoordinator(
        storage=storage,
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=ParquetSilverSink(storage),
        manifest_repo=_InMemoryManifestRepo(),
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_bad_q",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="z1",
        source_filename="wrong.parquet",
    )
    res = await reprocessor.preview(
        ReprocessQuarantineCommand(
            quarantine_uri=bad_uri,
            context=ctx,
            meter_assets=[],
        )
    )
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_QUARANTINE_SCHEMA"


@pytest.mark.unit
async def test_pyiceberg_sink_commits_idempotent_avro_manifest_snapshot(tmp_path: Path) -> None:
    storage = ObstoreObjectStorage.in_memory()
    warehouse_dir = tmp_path / "iceberg_warehouse"
    warehouse_dir.mkdir(parents=True, exist_ok=True)
    catalog = SqlCatalog(
        "test_cell_catalog",
        uri=f"sqlite:///{tmp_path}/iceberg_catalog.db",
        warehouse=f"file://{warehouse_dir}",
    )

    sink = IcebergRestSilverSink(
        quarantine_sink=ParquetSilverSink(storage),
        config=IcebergRestConfig(
            catalog_url="https://polaris.internal",
            namespace="ami_silver",
            table_name="meter_readings",
        ),
        catalog=catalog,
    )
    try:
        bronze_uri = (
            await storage.put_bytes("bronze/zonos/2026-10-31/ice.json", _zonos_sample_bytes())
        ).unwrap()
        ctx = BatchIngestContext(
            batch_id="ig_bat_ice_real",
            hes_vendor=HesVendor.ZONOS,
            hes_endpoint_key="zonos_main",
            source_filename="zonos.json",
        )
        outcome = (
            await ProcessBronzeBatchCoordinator(
                storage=storage,
                parser_registry=default_vendor_parser_registry(),
                pre_vee_engine=PolarsPreVeeEngine(),
                silver_sink=sink,
                manifest_repo=_InMemoryManifestRepo(),
            ).execute(
                ProcessBronzeBatchCommand(
                    bronze_uri=bronze_uri,
                    context=ctx,
                    meter_assets=[_asset("MTR-KNOWN")],
                )
            )
        ).unwrap()

        assert outcome.silver_receipt is not None
        assert outcome.pre_vee is not None
        assert outcome.silver_receipt.sink_name == "iceberg_rest"
        assert outcome.silver_receipt.snapshot_ref.startswith("iceberg_snap:")

        # Idempotent retry of same batch_id returns existing snapshot without duplicating rows!
        dup_receipt = (await sink.write_silver(outcome.pre_vee.silver_table, ctx)).unwrap()
        assert dup_receipt.snapshot_ref == outcome.silver_receipt.snapshot_ref

        # Concurrent distinct batch_id writes serialize cleanly without table creation race!
        ctx_b2 = BatchIngestContext(
            batch_id="ig_bat_ice_concurrent_2",
            hes_vendor=HesVendor.ZONOS,
            hes_endpoint_key="zonos_main",
            source_filename="zonos2.json",
        )
        r1, r2 = await asyncio.gather(
            sink.write_silver(outcome.pre_vee.silver_table, ctx),
            sink.write_silver(outcome.pre_vee.silver_table, ctx_b2),
        )
        assert r1.is_ok
        assert r2.is_ok

        iceberg_table = catalog.load_table(("ami_silver", "meter_readings"))
        scanned = iceberg_table.scan().to_arrow()
        # 2 rows from ig_bat_ice_real + 2 rows from ig_bat_ice_concurrent_2 = 4 rows (no duplicate!)
        assert scanned.num_rows == 4
        assert set(scanned["meter_serial"].to_pylist()) == {"MTR-KNOWN"}
    finally:
        sink.close()


@pytest.mark.unit
async def test_iceberg_config_hides_bearer_token_supports_empty_write_noop() -> None:
    cfg = IcebergRestConfig(
        catalog_url="https://polaris.internal/",
        namespace="ami_silver",
        table_name="readings",
        warehouse="s3://cell-warehouse",
        bearer_token="tok_secret_123",
        extra_properties=(("header.X-Cell", "cell-01"),),
    )
    assert "tok_secret_123" not in repr(cfg)
    props = cfg.to_catalog_properties()
    assert props["uri"] == "https://polaris.internal"
    assert props["warehouse"] == "s3://cell-warehouse"
    assert props["token"] == "tok_secret_123"
    assert props["header.X-Cell"] == "cell-01"

    storage = ObstoreObjectStorage.in_memory()
    sink = IcebergRestSilverSink(quarantine_sink=ParquetSilverSink(storage), config=cfg)
    ctx = BatchIngestContext(
        batch_id="ig_bat_empty",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="empty.json",
    )
    empty_tbl = pa.table({"meter_serial": pa.array([], type=pa.string())})
    receipt = (await sink.write_silver(empty_tbl, ctx)).unwrap()
    assert receipt.committed_rows == 0
    assert receipt.snapshot_ref == "iceberg_noop:empty"


@pytest.mark.unit
async def test_parquet_sink_handles_empty_tables_cleanly() -> None:
    storage = ObstoreObjectStorage.in_memory()
    sink = ParquetSilverSink(storage)
    ctx = BatchIngestContext(
        batch_id="ig_bat_pq_empty",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="empty.json",
    )
    empty_tbl = pa.table({"meter_serial": pa.array([], type=pa.string())})
    receipt = (await sink.write_silver(empty_tbl, ctx)).unwrap()
    assert receipt.committed_rows == 0
    assert receipt.silver_uri is None
    assert (await sink.write_quarantine(empty_tbl, ctx)).unwrap() is None


@pytest.mark.unit
async def test_clickhouse_sink_handles_empty_silver_delegates_quarantine() -> None:
    storage = ObstoreObjectStorage.in_memory()
    sink = ClickHouseSilverSink(
        _RecordingArrowTransport(),
        quarantine_sink=ParquetSilverSink(storage),
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_ch_empty",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="empty.json",
    )
    empty_tbl = pa.table({"meter_serial": pa.array([], type=pa.string())})
    receipt = (await sink.write_silver(empty_tbl, ctx)).unwrap()
    assert receipt.committed_rows == 0
    assert receipt.snapshot_ref == "clickhouse_noop:empty"
    q_uri = (await sink.write_quarantine(pa.table({"row_index": [0]}), ctx)).unwrap()
    assert q_uri is not None
    assert (await storage.exists(q_uri)).unwrap() is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_obstore_mid_stream_generic_error_yields_storage_io_error_on_none_codec(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FailingObstoreStream:
        def __aiter__(self) -> AsyncIterator[bytes]:
            return self._iterate()

        async def _iterate(self) -> AsyncIterator[bytes]:
            yield b"first-chunk"
            raise obstore_exc.GenericError("socket reset Bearer secret-token-xyz")

    async def _fake_get_async(_store: object, _key: str) -> _FailingObstoreStream:
        return _FailingObstoreStream()

    monkeypatch.setattr(
        "storage.adapters.obstore_adapter.obstore.get_async",
        _fake_get_async,
    )
    storage = ObstoreObjectStorage.in_memory()
    stream_res = await storage.open_read_stream(f"{storage.base_uri}/bronze/batch.json")
    assert stream_res.is_ok

    chunks: list[bytes] = []
    errors: list[DomainError] = []
    async for chunk_res in StorageCodec.iter_decompress_stream(
        stream_res.unwrap(),
        CompressionCodec.NONE,
    ):
        if chunk_res.is_ok:
            chunks.append(chunk_res.unwrap())
        else:
            errors.append(chunk_res.unwrap_err())

    assert chunks == [b"first-chunk"]
    assert len(errors) == 1
    assert isinstance(errors[0], TransientError)
    assert errors[0].code == "STORAGE_IO_ERROR"
    assert "secret-token-xyz" not in errors[0].message
