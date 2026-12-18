"""Concurrent Bulkhead Outage Burst & Sharded Streaming AMI Scale Verification Runner."""

from __future__ import annotations

import asyncio
import math
import resource
import sys
import tempfile
import time
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import structlog

from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryStatus,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from delivery_ledger.executor import TwoPhaseDeliveryExecutor
from energy.entities.models import (
    BatchStatus,
    DeliverySourceRefType,
    HesVendor,
    MeterAsset,
    MeterAssetVeeSnapshot,
)
from energy.logic.vee.engine_rules.engine import PolarsPreVeeEngine
from energy.logic.vee.pipeline.process_bronze_batch import (
    InMemoryMeterAssetSnapshot,
    ProcessBronzeBatchCommand,
    ProcessBronzeBatchCoordinator,
)
from energy.logic.vee.ports import (
    BatchIngestContext,
    SilverCommitReceipt,
)
from energy.logic.vee.sinks.parquet_sink import ParquetSilverSink
from energy.normalizers.parsers.factory import default_vendor_parser_registry
from energy.workflows.activities import OutageBatchActivities
from energy.workflows.contracts import UtilityTopic
from energy.workflows.gateways.enterprise.oms_generic import OmsHttpPublisher
from pubsub import (
    BatchDisposition,
    ConsumerVerdict,
    InMemoryBatchConsumer,
    InMemoryEventBus,
    InMemoryMessagePublisher,
    ReceivedMessage,
    dlq_topic_for,
)
from seedwork import DomainError, Result, TransientError
from simulators.common.asgi_transport import AsgiHttpClientAdapter
from simulators.common.payload_spec import (
    ErrorInjectionProfile,
    IntervalGenerationSpec,
    MeterFleetSpec,
    build_meter_fleet,
)
from simulators.hes.landis_gyr.generator import iter_cmep_csv_chunks
from simulators.oms.core.server import create_oms_core_simulator_app
from simulators.outage_burst_bench.in_memory_stores import (
    InMemoryBatchManifestStore,
    InMemoryDeliveryLedgerStore,
    InMemoryMeterAssetStore,
    InMemoryMeterEventStore,
)
from simulators.outage_burst_bench.models import OutageBurstConfig, OutageBurstReport
from simulators.outage_burst_bench.outage_burst_generator import (
    iter_outage_burst_batches,
    iter_outage_burst_envelopes,
)
from storage import StorageLayer
from storage.adapters.filesystem import FileSystemObjectStorage
from temporal import StreamBatchMessageDto

logger = structlog.get_logger(__name__)


def _to_vee_snapshots(assets: Sequence[MeterAsset]) -> tuple[MeterAssetVeeSnapshot, ...]:
    return tuple(
        MeterAssetVeeSnapshot(
            meter_serial=asset.meter_serial,
            effective_from_utc=asset.effective_from_utc,
            effective_to_utc=asset.effective_to_utc,
            iana_timezone=asset.iana_timezone,
            multiplier=asset.multiplier,
            register_digits=asset.register_digits,
            is_solar_bidirectional=asset.is_solar_bidirectional,
            service_point_code=asset.service_point_code,
        )
        for asset in assets
    )


def _percentile(sorted_values: Sequence[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return sorted_values[0]
    rank = (pct / 100.0) * (len(sorted_values) - 1)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return sorted_values[low]
    weight = rank - low
    return sorted_values[low] * (1.0 - weight) + sorted_values[high] * weight


def _current_peak_rss_mb() -> float:
    """Measure real OS peak Resident Set Size (includes Rust/Polars, PyArrow, libxml2, Python)."""
    raw_rss = float(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    # macOS reports ru_maxrss in bytes; Linux reports KiB.
    if sys.platform == "darwin":
        return raw_rss / (1024.0 * 1024.0)
    return raw_rss / 1024.0


def _write_stream_to_bronze_file_sync(
    *,
    root_dir: Path,
    relative_key: str,
    spec: IntervalGenerationSpec,
) -> str:
    """Stream CMEP CSV chunks straight to disk in O(1) memory with CWE-22 containment & atomic rename."""
    cleaned = relative_key.strip()
    if not cleaned or "\x00" in cleaned or "\\" in cleaned or cleaned.startswith("/"):
        raise ValueError(f"Unsafe relative_key rejected: {relative_key!r}")
    if any(seg in (".", "..") for seg in cleaned.split("/") if seg):
        raise ValueError(f"Path traversal segment rejected in relative_key: {relative_key!r}")
    resolved_root = root_dir.resolve()
    dest_path = (resolved_root / cleaned).resolve()
    if not dest_path.is_relative_to(resolved_root) or dest_path == resolved_root:
        raise ValueError(f"relative_key escapes root_dir: {relative_key!r}")
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest_path.with_name(f".{dest_path.name}.tmp")
    try:
        with tmp_path.open("wb") as fh:
            for chunk in iter_cmep_csv_chunks(spec, rows_per_chunk=2_000):
                fh.write(chunk)
        tmp_path.replace(dest_path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    return dest_path.as_uri()


class _OutageBatchActivityAdapter:
    """Bridges InMemoryBatchConsumer messages into OutageBatchActivities without broker coupling."""

    def __init__(self, activities: OutageBatchActivities) -> None:
        self._activities = activities

    async def handle_batch(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        if not messages:
            return BatchDisposition.ack_all()
        encoded = tuple(
            StreamBatchMessageDto.from_raw(
                topic=msg.topic,
                ack_token=msg.ack_token,
                message_id=msg.message_id,
                payload_bytes=msg.payload_bytes,
                key=msg.key,
                partition=msg.partition,
                offset=msg.offset,
            )
            for msg in messages
        )
        outcome = await self._activities.process_batch_messages(encoded)
        if outcome.nack_batch:
            return BatchDisposition.nack_all()
        if not outcome.rejected_coordinates:
            return BatchDisposition.ack_all()
        overrides = {
            coord.ack_token: ConsumerVerdict.REJECT for coord in outcome.rejected_coordinates
        }
        return BatchDisposition.with_overrides(
            default_verdict=ConsumerVerdict.ACK,
            overrides=overrides,
        )


class _PostOmsCrashOnceHandler:
    """Runs OutageBatchActivities to completion (DB + OMS), then crashes before offset ACK."""

    def __init__(self, inner: _OutageBatchActivityAdapter) -> None:
        self._inner = inner
        self.crashed_once = False

    async def handle_batch(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        disposition = await self._inner.handle_batch(messages)
        if not self.crashed_once:
            self.crashed_once = True
            raise RuntimeError("Simulated SIGKILL after OMS publish but before Kafka offset commit")
        return disposition


class _FailOnceSilverSink:
    """Wraps ``ParquetSilverSink`` and fails the first ``write_silver`` call to simulate mid-batch crash."""

    def __init__(self, inner: ParquetSilverSink) -> None:
        self._inner = inner
        self._failed_once = False
        self.write_silver_calls = 0

    @property
    def sink_name(self) -> str:
        return self._inner.sink_name

    async def write_silver(
        self,
        table: pa.Table,
        context: BatchIngestContext,
    ) -> Result[SilverCommitReceipt, DomainError]:
        self.write_silver_calls += 1
        if not self._failed_once:
            self._failed_once = True
            return Result.fail(
                TransientError(
                    code="SIMULATED_AMI_WORKER_CRASH",
                    message="Simulated mid-batch worker failure during Silver commit.",
                    remediation_hint="Retry ProcessBronzeBatchCoordinator from FAILED manifest.",
                )
            )
        return await self._inner.write_silver(table, context)

    async def write_quarantine(
        self,
        table: pa.Table,
        context: BatchIngestContext,
    ) -> Result[str | None, DomainError]:
        return await self._inner.write_quarantine(table, context)


class OutageBurstBenchmarkRunner:
    """Runs simultaneous streaming Outage Last-Gasp bursts + sharded AMI backfills & certifies SLAs."""

    def __init__(self, config: OutageBurstConfig | None = None) -> None:
        self._config = config or OutageBurstConfig()

    async def run(self) -> OutageBurstReport:
        """Execute both bulkhead lanes concurrently and verify all SLA, RAM & zero-loss invariants."""
        cfg = self._config
        assets = build_meter_fleet(
            MeterFleetSpec(
                meter_count=cfg.ami_meter_count,
                hes_vendor=HesVendor.LANDIS_GYR,
                feeder_count=cfg.outage_feeder_count,
            )
        )
        baseline_rss_mb = _current_peak_rss_mb()
        baseline_arrow_mb = float(pa.default_memory_pool().max_memory() or 0) / (1024.0 * 1024.0)

        with tempfile.TemporaryDirectory(prefix="integrena_outage_bench_") as tmp_dir:
            root = Path(tmp_dir)
            async with asyncio.TaskGroup() as tg:
                outage_task = tg.create_task(self._run_outage_burst_lane(assets))
                ami_task = tg.create_task(self._run_ami_backfill_lane(assets, root))
            outage_res = outage_task.result()
            ami_res = ami_task.result()

            crash_verified = True
            if cfg.verify_crash_recovery:
                crash_verified = await self._verify_crash_recovery(assets, root)

        peak_rss_mb = _current_peak_rss_mb()
        raw_arrow_bytes = pa.default_memory_pool().max_memory()
        peak_arrow_pool_mb = float(raw_arrow_bytes or 0) / (1024.0 * 1024.0)
        rss_growth_mb = max(0.0, peak_rss_mb - baseline_rss_mb)
        arrow_pool_growth_mb = max(0.0, peak_arrow_pool_mb - baseline_arrow_mb)

        (
            events_pub,
            unique_persisted,
            oms_delivered,
            dlq_count,
            outage_elapsed,
            e2e_latencies_ms,
            batch_proc_latencies_ms,
        ) = outage_res
        (
            ami_batches,
            raw_rows,
            valid_rows,
            quarantined_rows,
            duplicate_rows,
            ami_elapsed,
            zero_loss_ok,
        ) = ami_res

        sorted_e2e = sorted(e2e_latencies_ms)
        e2e_p50 = _percentile(sorted_e2e, 50.0)
        e2e_p95 = _percentile(sorted_e2e, 95.0)
        e2e_p99 = _percentile(sorted_e2e, 99.0)
        e2e_max = sorted_e2e[-1] if sorted_e2e else 0.0
        batch_proc_p99 = _percentile(sorted(batch_proc_latencies_ms), 99.0)

        outage_eps = events_pub / max(outage_elapsed, 1e-6)
        ami_rps = raw_rows / max(ami_elapsed, 1e-6)

        failures: list[str] = []
        if e2e_p99 >= cfg.outage_sla_p99_ms:
            failures.append(
                f"Outage burst E2E P99 latency {e2e_p99:.2f}ms exceeded SLA threshold {cfg.outage_sla_p99_ms:.2f}ms"
            )
        if unique_persisted != cfg.outage_event_count:
            failures.append(
                f"Expected {cfg.outage_event_count} unique outages persisted, got {unique_persisted}"
            )
        max_expected_oms = cfg.outage_event_count + cfg.effective_duplicate_count
        if oms_delivered < cfg.outage_event_count or oms_delivered > max_expected_oms:
            failures.append(
                f"Expected OMS outage alerts in [{cfg.outage_event_count}, {max_expected_oms}], "
                f"got {oms_delivered}"
            )
        if dlq_count != cfg.outage_poison_pill_count:
            failures.append(
                f"Expected {cfg.outage_poison_pill_count} poison pills in DLQ, got {dlq_count}"
            )
        if not zero_loss_ok:
            failures.append("AMI zero-loss invariant raw == valid + quarantined + duplicate failed")
        if not crash_verified:
            failures.append("3-way crash/SIGKILL zero-loss idempotent recovery verification failed")
        if peak_rss_mb > cfg.max_peak_ram_mb:
            failures.append(
                f"Peak process RSS {peak_rss_mb:.2f}MB exceeded limit {cfg.max_peak_ram_mb:.2f}MB"
            )

        report = OutageBurstReport(
            outage_events_published=events_pub,
            outage_unique_persisted=unique_persisted,
            outage_oms_delivered=oms_delivered,
            outage_poison_pills_dlq=dlq_count,
            outage_elapsed_seconds=outage_elapsed,
            outage_throughput_eps=outage_eps,
            outage_e2e_latency_p50_ms=e2e_p50,
            outage_e2e_latency_p95_ms=e2e_p95,
            outage_e2e_latency_p99_ms=e2e_p99,
            outage_e2e_latency_max_ms=e2e_max,
            outage_batch_proc_p99_ms=batch_proc_p99,
            ami_batches_processed=ami_batches,
            ami_raw_rows=raw_rows,
            ami_valid_rows=valid_rows,
            ami_quarantined_rows=quarantined_rows,
            ami_duplicate_rows=duplicate_rows,
            ami_elapsed_seconds=ami_elapsed,
            ami_throughput_rps=ami_rps,
            ami_zero_loss_verified=zero_loss_ok,
            crash_recovery_verified=crash_verified,
            peak_rss_mb=peak_rss_mb,
            peak_arrow_pool_mb=peak_arrow_pool_mb,
            sla_passed=len(failures) == 0,
            failure_reasons=tuple(failures),
            baseline_rss_mb=baseline_rss_mb,
            rss_growth_mb=rss_growth_mb,
            arrow_pool_growth_mb=arrow_pool_growth_mb,
        )
        logger.info(
            "outage_burst_benchmark_completed",
            sla_passed=report.sla_passed,
            outage_eps=round(report.outage_throughput_eps, 2),
            outage_e2e_p99_ms=round(report.outage_e2e_latency_p99_ms, 3),
            ami_rps=round(report.ami_throughput_rps, 2),
            peak_rss_mb=round(report.peak_rss_mb, 2),
            peak_arrow_pool_mb=round(report.peak_arrow_pool_mb, 2),
        )
        return report

    async def _run_outage_burst_lane(
        self,
        assets: tuple[MeterAsset, ...],
    ) -> tuple[int, int, int, int, float, list[float], list[float]]:
        cfg = self._config
        bus = InMemoryEventBus(num_partitions=8)
        publisher = InMemoryMessagePublisher(bus)
        await publisher.start()

        oms_app, oms_state = create_oms_core_simulator_app()
        ledger_store = InMemoryDeliveryLedgerStore(retain_request_payload_json=False)
        delivery_executor = TwoPhaseDeliveryExecutor(ledger_repo=ledger_store)
        meter_store = InMemoryMeterAssetStore(assets)
        meter_event_store = InMemoryMeterEventStore()

        topic_name = UtilityTopic.OUTAGES_REALTIME.value
        dest_uri = f"memory://{topic_name}"

        async with AsgiHttpClientAdapter(oms_app) as oms_http:
            oms_publisher = OmsHttpPublisher(
                endpoint_url="http://simulator.local/oms/v1/outages",
                http_client=oms_http,
                delivery_executor=delivery_executor,
            )
            processor = _OutageBatchActivityAdapter(
                OutageBatchActivities(
                    meter_asset_repo=meter_store,
                    meter_event_repo=meter_event_store,
                    oms_publisher=oms_publisher,
                )
            )
            consumer = InMemoryBatchConsumer(
                bus,
                source_uri=dest_uri,
                group_id="outage-burst-bench-group",
                handler=processor.handle_batch,
                dlq_publisher=publisher,
                max_batch_size=cfg.outage_batch_size,
            )
            await consumer.start()

            work_ready = asyncio.Event()
            producer_done = asyncio.Event()
            published_total = 0
            batch_proc_latencies_ms: list[float] = []

            async def _produce_stream() -> None:
                nonlocal published_total
                try:
                    for batch in iter_outage_burst_batches(
                        event_count=cfg.outage_event_count,
                        feeder_count=cfg.outage_feeder_count,
                        assets=assets,
                        batch_size=cfg.outage_batch_size,
                        duplicate_count=cfg.effective_duplicate_count,
                        poison_pill_count=cfg.outage_poison_pill_count,
                    ):
                        (await publisher.publish_batch(dest_uri, batch)).unwrap()
                        published_total += len(batch)
                        work_ready.set()
                        await asyncio.sleep(0)
                finally:
                    producer_done.set()
                    work_ready.set()

            async def _consume_stream() -> None:
                consumed_total = 0
                while True:
                    work_ready.clear()
                    batch_start = time.perf_counter()
                    processed = (await consumer.consume_once()).unwrap()
                    if processed > 0:
                        consumed_total += processed
                        batch_proc_latencies_ms.append((time.perf_counter() - batch_start) * 1000.0)
                        await asyncio.sleep(0)
                        continue
                    if producer_done.is_set():
                        final_start = time.perf_counter()
                        final_check = (await consumer.consume_once()).unwrap()
                        if final_check > 0:
                            consumed_total += final_check
                            batch_proc_latencies_ms.append(
                                (time.perf_counter() - final_start) * 1000.0
                            )
                            continue
                        if consumed_total < published_total:
                            raise RuntimeError(
                                f"Outage burst consumer stalled with uncommitted messages: "
                                f"consumed={consumed_total}, published={published_total}"
                            )
                        break
                    await work_ready.wait()

            try:
                t0 = time.perf_counter()
                async with asyncio.TaskGroup() as tg:
                    tg.create_task(_produce_stream())
                    tg.create_task(_consume_stream())
                elapsed = time.perf_counter() - t0
            finally:
                await consumer.stop()
                await publisher.close()

        e2e_latencies_ms = [
            lat for batch in oms_state.oms_batches for lat in batch.detection_latencies_ms
        ]
        dlq_messages = bus.topic_messages(dlq_topic_for(topic_name))
        return (
            published_total,
            meter_event_store.total_records,
            oms_state.total_oms_outages_received,
            len(dlq_messages),
            elapsed,
            e2e_latencies_ms,
            batch_proc_latencies_ms,
        )

    async def _run_ami_backfill_lane(
        self,
        assets: tuple[MeterAsset, ...],
        root_dir: Path,
    ) -> tuple[int, int, int, int, int, float, bool]:
        """Stream sharded Bronze CSV drops through ``ProcessBronzeBatchCoordinator`` in bounded RAM."""
        cfg = self._config
        store_root = root_dir / "object_store"
        storage = FileSystemObjectStorage(store_root)
        silver_sink = ParquetSilverSink(storage)
        manifest_repo = InMemoryBatchManifestStore()
        parser_registry = default_vendor_parser_registry()
        pre_vee = PolarsPreVeeEngine()
        coordinator = ProcessBronzeBatchCoordinator(
            storage=storage,
            parser_registry=parser_registry,
            pre_vee_engine=pre_vee,
            silver_sink=silver_sink,
            manifest_repo=manifest_repo,
        )

        total_raw = 0
        total_valid = 0
        total_quarantined = 0
        total_duplicate = 0
        batches_processed = 0
        all_balanced = True

        t0 = time.perf_counter()
        shard_size = cfg.ami_meters_per_batch
        for shard_idx, start_i in enumerate(range(0, len(assets), shard_size)):
            shard_assets = assets[start_i : start_i + shard_size]
            serials = tuple(a.meter_serial for a in shard_assets)
            solar_serials = frozenset(
                a.meter_serial for a in shard_assets if a.is_solar_bidirectional
            )
            # Inject configured quarantine rows on shard 0 to verify exact reconciliation totals
            error_inj = (
                ErrorInjectionProfile(
                    corrupt_rows=cfg.ami_corrupt_rows,
                    unknown_meter_rows=cfg.ami_unknown_meter_rows,
                    negative_non_solar_rows=cfg.ami_negative_non_solar_rows,
                )
                if shard_idx == 0
                else ErrorInjectionProfile()
            )
            gen_spec = IntervalGenerationSpec(
                meter_serials=serials,
                start_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
                intervals_per_meter=cfg.ami_intervals_per_meter,
                solar_meter_serials=solar_serials,
                error_injection=error_inj,
            )
            batch_id = f"bat_outage_bench_{shard_idx + 1:03d}"
            bronze_key = storage.build_partitioned_key(
                layer=StorageLayer.BRONZE,
                stream_name=HesVendor.LANDIS_GYR.value,
                batch_id=batch_id,
                extension="csv",
                partition_date_utc=datetime(2026, 6, 1, tzinfo=UTC),
            ).unwrap()
            bronze_uri = await asyncio.to_thread(
                _write_stream_to_bronze_file_sync,
                root_dir=store_root,
                relative_key=bronze_key,
                spec=gen_spec,
            )

            result = await coordinator.execute(
                ProcessBronzeBatchCommand(
                    bronze_uri=bronze_uri,
                    context=BatchIngestContext(
                        batch_id=batch_id,
                        hes_vendor=HesVendor.LANDIS_GYR,
                        hes_endpoint_key="hes-east-01",
                        source_filename=f"{batch_id}.csv",
                        partition_date_utc=datetime(2026, 6, 1, tzinfo=UTC),
                    ),
                    meter_assets=InMemoryMeterAssetSnapshot(_to_vee_snapshots(shard_assets)),
                    chunk_size=cfg.ami_chunk_size,
                )
            )
            outcome = result.unwrap()
            m = outcome.manifest
            total_raw += m.raw_row_count
            total_valid += m.valid_row_count
            total_quarantined += m.quarantined_row_count
            total_duplicate += m.duplicate_row_count
            batches_processed += 1
            if (
                m.status not in (BatchStatus.NORMALIZED, BatchStatus.DELIVERED)
                or not m.is_zero_loss_balanced
            ):
                all_balanced = False
            await asyncio.sleep(0)

        elapsed = time.perf_counter() - t0
        expected_q = (
            cfg.ami_corrupt_rows + cfg.ami_unknown_meter_rows + cfg.ami_negative_non_solar_rows
        )
        zero_loss_ok = (
            all_balanced
            and total_raw == total_valid + total_quarantined + total_duplicate
            and total_quarantined == expected_q
        )
        return (
            batches_processed,
            total_raw,
            total_valid,
            total_quarantined,
            total_duplicate,
            elapsed,
            zero_loss_ok,
        )

    async def _verify_crash_recovery(
        self,
        assets: tuple[MeterAsset, ...],
        root_dir: Path,
    ) -> bool:
        """Execute 3 real crash/SIGKILL recovery proofs (Post-OMS, Phase 1->2 Ledger, Mid-Batch AMI)."""
        # Proof 1: Post-OMS pre-ACK Outage Burst crash -> restart replays uncommitted batch with 0 duplicate OMS deliveries
        bus = InMemoryEventBus(num_partitions=4)
        publisher = InMemoryMessagePublisher(bus)
        await publisher.start()

        oms_app, oms_state = create_oms_core_simulator_app()
        ledger_store = InMemoryDeliveryLedgerStore()
        delivery_executor = TwoPhaseDeliveryExecutor(ledger_repo=ledger_store)
        meter_event_store = InMemoryMeterEventStore()
        meter_store = InMemoryMeterAssetStore(assets[:5])
        dest_uri = f"memory://{UtilityTopic.OUTAGES_REALTIME.value}"
        envelopes = list(
            iter_outage_burst_envelopes(
                event_count=20,
                feeder_count=4,
                assets=assets[:5],
                burst_id="CRASH-RECOVERY",
            )
        )
        (await publisher.publish_batch(dest_uri, envelopes)).unwrap()

        async with AsgiHttpClientAdapter(oms_app) as oms_http:
            oms_publisher = OmsHttpPublisher(
                endpoint_url="http://simulator.local/oms/v1/outages",
                http_client=oms_http,
                delivery_executor=delivery_executor,
            )
            processor = _OutageBatchActivityAdapter(
                OutageBatchActivities(
                    meter_asset_repo=meter_store,
                    meter_event_repo=meter_event_store,
                    oms_publisher=oms_publisher,
                )
            )
            crash_wrapper = _PostOmsCrashOnceHandler(processor)
            consumer = InMemoryBatchConsumer(
                bus,
                source_uri=dest_uri,
                group_id="crash-recovery-group",
                handler=crash_wrapper.handle_batch,
                dlq_publisher=publisher,
                max_batch_size=20,
            )
            await consumer.start()
            try:
                first_poll = await consumer.consume_once()
                crashed = (
                    first_poll.is_err and first_poll.unwrap_err().code == "BATCH_HANDLER_FAILED"
                )
                pre_replay_outages = oms_state.total_oms_outages_received
                pre_replay_batches = len(oms_state.oms_batches)
                pre_replay_http_calls = oms_state.chaos.total_calls

                recovered_total = 0
                recovery_failed = False
                while True:
                    poll_res = await consumer.consume_once()
                    if poll_res.is_err:
                        recovery_failed = True
                        break
                    count = poll_res.unwrap()
                    if count == 0:
                        break
                    recovered_total += count
            finally:
                await consumer.stop()
                await publisher.close()

        outage_burst_ok = (
            crashed
            and not recovery_failed
            and pre_replay_outages == 20
            and pre_replay_batches > 0
            and recovered_total == 20
            and meter_event_store.total_records == 20
            and oms_state.total_oms_outages_received == 20
            and len(oms_state.oms_batches) == pre_replay_batches
            and oms_state.chaos.total_calls == pre_replay_http_calls
            and oms_state.duplicate_delivery_attempts == 0
        )

        # Proof 2: Phase 1->Phase 2 mid-send crash -> expired lease fails closed for reconciliation
        t_start = datetime.now(UTC)
        current_time = [t_start]
        crash_ledger = InMemoryDeliveryLedgerStore(clock_override=lambda: current_time[0])
        crash_executor = TwoPhaseDeliveryExecutor(
            ledger_repo=crash_ledger,
            lease_seconds=60,
        )
        req = DeliveryExecutionRequest(
            idempotency_key="crash:phase12:001",
            target_system="oracle_mdm",
            transport=DeliveryTransport.REST,
            source_ref_type=DeliverySourceRefType.BATCH,
            source_ref_id="bat_crash_p12",
            record_count=10,
            payload_bytes=b'{"test":true}',
        )

        async def _abort_mid_send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            raise asyncio.CancelledError("Simulated SIGKILL during HTTP send")

        cancelled = False
        try:
            await crash_executor.execute(req, _abort_mid_send)
        except asyncio.CancelledError:
            cancelled = True

        # Advance clock past the 60s lease window; next retry MUST fail closed with reconciliation required
        current_time[0] = t_start + timedelta(seconds=120)
        send_called = False

        async def _should_not_send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            nonlocal send_called
            send_called = True
            return Result.ok(DeliveryTransportOutcome(http_status_code=202, external_ack_id="bad"))

        reconcile_res = await crash_executor.execute(req, _should_not_send)
        persisted_entry = await crash_ledger.get_by_idempotency_key("crash:phase12:001")
        ledger_stale_ok = (
            cancelled
            and not send_called
            and reconcile_res.is_err
            and reconcile_res.unwrap_err().code
            == "DELIVERY_STALE_IN_FLIGHT_RECONCILIATION_REQUIRED"
            and persisted_entry is not None
            and persisted_entry.status is DeliveryStatus.IN_FLIGHT
            and persisted_entry.attempt_count == 1
        )

        # Proof 3: Mid-batch AMI worker crash -> PROCESSING->FAILED recovery -> NORMALIZED -> idempotent replay
        ami_root = root_dir / "crash_ami_store"
        storage = FileSystemObjectStorage(ami_root)
        manifest_repo = InMemoryBatchManifestStore()
        fail_once_sink = _FailOnceSilverSink(ParquetSilverSink(storage))
        coordinator = ProcessBronzeBatchCoordinator(
            storage=storage,
            parser_registry=default_vendor_parser_registry(),
            pre_vee_engine=PolarsPreVeeEngine(),
            silver_sink=fail_once_sink,
            manifest_repo=manifest_repo,
        )
        key = storage.build_partitioned_key(
            layer=StorageLayer.BRONZE,
            stream_name=HesVendor.LANDIS_GYR.value,
            batch_id="bat_crash_001",
            extension="csv",
            partition_date_utc=datetime(2026, 6, 2, tzinfo=UTC),
        ).unwrap()
        bronze_uri = await asyncio.to_thread(
            _write_stream_to_bronze_file_sync,
            root_dir=ami_root,
            relative_key=key,
            spec=IntervalGenerationSpec(
                meter_serials=(assets[0].meter_serial,),
                start_utc=datetime(2026, 6, 2, 0, 0, tzinfo=UTC),
                intervals_per_meter=4,
            ),
        )
        cmd = ProcessBronzeBatchCommand(
            bronze_uri=bronze_uri,
            context=BatchIngestContext(
                batch_id="bat_crash_001",
                hes_vendor=HesVendor.LANDIS_GYR,
                hes_endpoint_key="hes-east-01",
                source_filename="bat_crash_001.csv",
                partition_date_utc=datetime(2026, 6, 2, tzinfo=UTC),
            ),
            meter_assets=InMemoryMeterAssetSnapshot(_to_vee_snapshots(assets[:1])),
        )
        crash_run = await coordinator.execute(cmd)
        failed_manifest = await manifest_repo.get_by_id("bat_crash_001")
        recovered_res = await coordinator.execute(cmd)
        replay_res = await coordinator.execute(cmd)
        ami_ok = (
            crash_run.is_err
            and failed_manifest is not None
            and failed_manifest.status is BatchStatus.FAILED
            and recovered_res.is_ok
            and replay_res.is_ok
            and not recovered_res.unwrap().was_idempotent_replay
            and recovered_res.unwrap().manifest.status is BatchStatus.NORMALIZED
            and recovered_res.unwrap().manifest.valid_row_count == 4
            and replay_res.unwrap().was_idempotent_replay
            and replay_res.unwrap().manifest.silver_uri
            == recovered_res.unwrap().manifest.silver_uri
            and fail_once_sink.write_silver_calls == 2
        )
        return outage_burst_ok and ledger_stale_ok and ami_ok
