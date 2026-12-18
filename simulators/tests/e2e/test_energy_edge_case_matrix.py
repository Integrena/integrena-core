"""Mandatory Energy Edge-Case Test Matrix (docs/08 Section 2 items 1-11) E2E certification."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from urllib.parse import unquote, urlparse

import pyarrow.parquet as pq
import pytest
from temporalio import activity, workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import UnsandboxedWorkflowRunner, Worker

from delivery_ledger.executor import TwoPhaseDeliveryExecutor
from energy.entities.models import (
    HesVendor,
    InboundMeterEvent,
    MeterAsset,
    MeterAssetVeeSnapshot,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
    QualityFlag,
    QuarantineReasonCode,
    ServiceOrder,
    ServiceOrderType,
)
from energy.logic.vee.engine_rules.engine import PolarsPreVeeEngine
from energy.logic.vee.engine_rules.policy import (
    DstAmbiguousPolicy,
    VeePolicy,
)
from energy.logic.vee.pipeline.process_bronze_batch import (
    InMemoryMeterAssetSnapshot,
    ProcessBronzeBatchCommand,
    ProcessBronzeBatchCoordinator,
)
from energy.logic.vee.ports import BatchIngestContext
from energy.logic.vee.sinks.parquet_sink import ParquetSilverSink
from energy.normalizers.parsers import default_vendor_parser_registry
from energy.workflows.activities import OutageEscalationActivities
from energy.workflows.contracts import OutageEscalationSweepInput
from energy.workflows.definitions import (
    ENERGY_PASSTHROUGH_MODULES,
    OutageEscalationSweepWorkflow,
)
from energy.workflows.gateways.enterprise import (
    OmsHttpPublisher,
    SapIsuErpConnector,
)
from simulators.cis.sap_isu import create_sap_isu_simulator_app
from simulators.common import (
    AsgiHttpClientAdapter,
    ChaosPolicy,
    ErrorInjectionProfile,
    FaultMode,
    IntervalGenerationSpec,
    iter_local_dst_day_timestamps,
)
from simulators.hes.itron import generate_multispeak_xml_bytes
from simulators.hes.zonos import ZonosBillingProfileSpec, generate_zonos_profile_bytes
from simulators.oms.core import create_oms_core_simulator_app
from simulators.outage_burst_bench import (
    InMemoryBatchManifestStore,
    InMemoryDeliveryLedgerStore,
    InMemoryGlobalEntityMapStore,
    InMemoryMeterEventStore,
)
from storage import StorageLayer
from storage.adapters.filesystem import FileSystemObjectStorage
from temporal import WorkflowCatalog, WorkflowTaskQueue, build_critical_worker


def _read_parquet_rows(uri: str) -> list[dict[str, object]]:
    parsed = urlparse(uri)
    file_path = Path(unquote(parsed.path)) if parsed.scheme == "file" else Path(uri)
    table = pq.read_table(file_path)
    return list(table.to_pylist())


@workflow.defn(name="SapRetryAfterVerificationWorkflow")
class _SapRetryAfterWorkflow:
    @workflow.run
    async def run(self) -> str:
        result: object = await workflow.execute_activity(
            "sync_sap_with_retry_after",
            result_type=str,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(maximum_attempts=3),
        )
        return str(result)


@pytest.mark.e2e
async def test_edge_case_1_dst_spring_forward_emits_92_intervals_quarantines_gap(
    tmp_path: Path,
) -> None:
    storage = FileSystemObjectStorage(tmp_path / "dst_spring_store")
    coordinator = ProcessBronzeBatchCoordinator(
        storage=storage,
        parser_registry=default_vendor_parser_registry(),
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=ParquetSilverSink(storage),
        manifest_repo=InMemoryBatchManifestStore(),
    )
    asset = MeterAsset.create(
        meter_serial="MTR-DST-01",
        iana_timezone="America/Chicago",
        effective_from_utc=datetime(2025, 1, 1, tzinfo=UTC),
    ).unwrap()
    spring_snap = MeterAssetVeeSnapshot(
        meter_serial=asset.meter_serial,
        iana_timezone=asset.iana_timezone,
        effective_from_utc=asset.effective_from_utc,
    )

    spring_points = iter_local_dst_day_timestamps(
        year=2026, month=3, day=8, iana_timezone="America/Chicago"
    )
    spring_lines = [
        "meter_serial,service_point_id,reading_timestamp,interval_minutes,kwh_delivered,quality_flag,unit\n"
    ]
    for pt in spring_points:
        spring_lines.append(f"MTR-DST-01,SP-1,{pt.isoformat()},15,1.250,VALID,kWh\n")
    spring_lines.append("MTR-DST-01,SP-1,2026-03-08T02:15:00,15,1.250,VALID,kWh\n")
    spring_key = storage.build_partitioned_key(
        layer=StorageLayer.BRONZE,
        stream_name="landis_gyr",
        batch_id="bat_dst_spring",
        extension="csv",
        partition_date_utc=datetime(2026, 3, 8, tzinfo=UTC),
    ).unwrap()
    spring_uri = (
        await storage.put_bytes(spring_key, "".join(spring_lines).encode("utf-8"))
    ).unwrap()
    spring_out = (
        await coordinator.execute(
            ProcessBronzeBatchCommand(
                bronze_uri=spring_uri,
                context=BatchIngestContext(
                    batch_id="bat_dst_spring",
                    hes_vendor=HesVendor.LANDIS_GYR,
                    hes_endpoint_key="hes-chi",
                    source_filename="spring.csv",
                    partition_date_utc=datetime(2026, 3, 8, tzinfo=UTC),
                ),
                meter_assets=InMemoryMeterAssetSnapshot((spring_snap,)),
                vee_policy=VeePolicy(
                    dst_ambiguous_policy=DstAmbiguousPolicy.QUARANTINE_MISSING_OFFSET
                ),
            )
        )
    ).unwrap()
    assert spring_out.manifest.valid_row_count == 92
    assert spring_out.manifest.quarantined_row_count == 1
    assert spring_out.manifest.quarantine_uri is not None
    q_rows = _read_parquet_rows(spring_out.manifest.quarantine_uri)
    assert q_rows[0]["reason_code"] == QuarantineReasonCode.INVALID_TIMESTAMP.value


@pytest.mark.e2e
async def test_edge_case_2_dst_fall_back_emits_100_distinct_utc_quarantines_naive(
    tmp_path: Path,
) -> None:
    storage = FileSystemObjectStorage(tmp_path / "dst_fall_store")
    coordinator = ProcessBronzeBatchCoordinator(
        storage=storage,
        parser_registry=default_vendor_parser_registry(),
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=ParquetSilverSink(storage),
        manifest_repo=InMemoryBatchManifestStore(),
    )
    asset = MeterAsset.create(
        meter_serial="MTR-DST-01",
        iana_timezone="America/Chicago",
        effective_from_utc=datetime(2025, 1, 1, tzinfo=UTC),
    ).unwrap()
    fall_snap = MeterAssetVeeSnapshot(
        meter_serial=asset.meter_serial,
        iana_timezone=asset.iana_timezone,
        effective_from_utc=asset.effective_from_utc,
    )

    fall_points = iter_local_dst_day_timestamps(
        year=2026, month=11, day=1, iana_timezone="America/Chicago"
    )
    fall_lines = [
        "meter_serial,service_point_id,reading_timestamp,interval_minutes,kwh_delivered,quality_flag,unit\n"
    ]
    for pt in fall_points:
        fall_lines.append(f"MTR-DST-01,SP-1,{pt.isoformat()},15,1.250,VALID,kWh\n")
    fall_lines.append("MTR-DST-01,SP-1,2026-11-01T01:15:00,15,1.250,VALID,kWh\n")
    fall_key = storage.build_partitioned_key(
        layer=StorageLayer.BRONZE,
        stream_name="landis_gyr",
        batch_id="bat_dst_fall",
        extension="csv",
        partition_date_utc=datetime(2026, 11, 1, tzinfo=UTC),
    ).unwrap()
    fall_uri = (await storage.put_bytes(fall_key, "".join(fall_lines).encode("utf-8"))).unwrap()
    fall_out = (
        await coordinator.execute(
            ProcessBronzeBatchCommand(
                bronze_uri=fall_uri,
                context=BatchIngestContext(
                    batch_id="bat_dst_fall",
                    hes_vendor=HesVendor.LANDIS_GYR,
                    hes_endpoint_key="hes-chi",
                    source_filename="fall.csv",
                    partition_date_utc=datetime(2026, 11, 1, tzinfo=UTC),
                ),
                meter_assets=InMemoryMeterAssetSnapshot((fall_snap,)),
                vee_policy=VeePolicy(
                    dst_ambiguous_policy=DstAmbiguousPolicy.QUARANTINE_MISSING_OFFSET
                ),
            )
        )
    ).unwrap()
    assert fall_out.manifest.valid_row_count == 100
    assert fall_out.manifest.quarantined_row_count == 1
    assert fall_out.manifest.silver_uri is not None
    assert fall_out.manifest.quarantine_uri is not None
    silver_rows = _read_parquet_rows(fall_out.manifest.silver_uri)
    assert len({row["measured_at_utc"] for row in silver_rows}) == 100
    fall_q_rows = _read_parquet_rows(fall_out.manifest.quarantine_uri)
    assert fall_q_rows[0]["reason_code"] == QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.value


@pytest.mark.e2e
async def test_edge_case_3_itron_5_digit_register_rollover_computes_15_5_kwh_delta(
    tmp_path: Path,
) -> None:
    storage = FileSystemObjectStorage(tmp_path / "rollover_store")
    coordinator = ProcessBronzeBatchCoordinator(
        storage=storage,
        parser_registry=default_vendor_parser_registry(),
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=ParquetSilverSink(storage),
        manifest_repo=InMemoryBatchManifestStore(),
    )
    std_asset = MeterAsset.create(
        meter_serial="ITR-STD-01",
        iana_timezone="America/Chicago",
        effective_from_utc=datetime(2025, 1, 1, tzinfo=UTC),
        register_digits=5,
        is_solar_bidirectional=False,
    ).unwrap()
    std_rollover_snap = MeterAssetVeeSnapshot(
        meter_serial=std_asset.meter_serial,
        iana_timezone=std_asset.iana_timezone,
        effective_from_utc=std_asset.effective_from_utc,
        register_digits=std_asset.register_digits,
        is_solar_bidirectional=std_asset.is_solar_bidirectional,
    )
    xml_bytes = generate_multispeak_xml_bytes(
        IntervalGenerationSpec(
            meter_serials=("ITR-STD-01",),
            start_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
            intervals_per_meter=2,
            error_injection=ErrorInjectionProfile(register_rollover_pairs=1),
        )
    )
    key = storage.build_partitioned_key(
        layer=StorageLayer.BRONZE,
        stream_name="itron",
        batch_id="bat_itr_rollover",
        extension="xml",
        partition_date_utc=datetime(2026, 6, 1, tzinfo=UTC),
    ).unwrap()
    bronze_uri = (await storage.put_bytes(key, xml_bytes)).unwrap()
    out = (
        await coordinator.execute(
            ProcessBronzeBatchCommand(
                bronze_uri=bronze_uri,
                context=BatchIngestContext(
                    batch_id="bat_itr_rollover",
                    hes_vendor=HesVendor.ITRON,
                    hes_endpoint_key="itron-west",
                    source_filename="itr_rollover.xml",
                    partition_date_utc=datetime(2026, 6, 1, tzinfo=UTC),
                ),
                meter_assets=InMemoryMeterAssetSnapshot((std_rollover_snap,)),
            )
        )
    ).unwrap()
    assert out.manifest.silver_uri is not None
    silver_rows = _read_parquet_rows(out.manifest.silver_uri)
    rollover_rows = [
        r for r in silver_rows if r["quality_flag"] == QualityFlag.REGISTER_ROLLOVER_ADJUSTED.value
    ]
    assert len(rollover_rows) == 1
    assert Decimal(str(rollover_rows[0]["consumption_delta"])) == Decimal("15.500000")


@pytest.mark.e2e
async def test_edge_case_4_solar_export_accepted_non_solar_negative_quarantined(
    tmp_path: Path,
) -> None:
    storage = FileSystemObjectStorage(tmp_path / "solar_store")
    coordinator = ProcessBronzeBatchCoordinator(
        storage=storage,
        parser_registry=default_vendor_parser_registry(),
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=ParquetSilverSink(storage),
        manifest_repo=InMemoryBatchManifestStore(),
    )
    std_asset = MeterAsset.create(
        meter_serial="ITR-STD-01",
        iana_timezone="America/Chicago",
        effective_from_utc=datetime(2025, 1, 1, tzinfo=UTC),
        is_solar_bidirectional=False,
    ).unwrap()
    solar_asset = MeterAsset.create(
        meter_serial="ITR-SOL-01",
        iana_timezone="America/Chicago",
        effective_from_utc=datetime(2025, 1, 1, tzinfo=UTC),
        is_solar_bidirectional=True,
    ).unwrap()
    solar_snaps = (
        MeterAssetVeeSnapshot(
            meter_serial=std_asset.meter_serial,
            iana_timezone=std_asset.iana_timezone,
            effective_from_utc=std_asset.effective_from_utc,
            is_solar_bidirectional=std_asset.is_solar_bidirectional,
        ),
        MeterAssetVeeSnapshot(
            meter_serial=solar_asset.meter_serial,
            iana_timezone=solar_asset.iana_timezone,
            effective_from_utc=solar_asset.effective_from_utc,
            is_solar_bidirectional=solar_asset.is_solar_bidirectional,
        ),
    )

    xml_bytes = generate_multispeak_xml_bytes(
        IntervalGenerationSpec(
            meter_serials=("ITR-STD-01", "ITR-SOL-01"),
            start_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
            intervals_per_meter=2,
            include_solar_export=True,
            solar_meter_serials=frozenset({"ITR-SOL-01"}),
            error_injection=ErrorInjectionProfile(negative_non_solar_rows=1),
        )
    )
    key = storage.build_partitioned_key(
        layer=StorageLayer.BRONZE,
        stream_name="itron",
        batch_id="bat_itr_solar",
        extension="xml",
        partition_date_utc=datetime(2026, 6, 1, tzinfo=UTC),
    ).unwrap()
    bronze_uri = (await storage.put_bytes(key, xml_bytes)).unwrap()
    out = (
        await coordinator.execute(
            ProcessBronzeBatchCommand(
                bronze_uri=bronze_uri,
                context=BatchIngestContext(
                    batch_id="bat_itr_solar",
                    hes_vendor=HesVendor.ITRON,
                    hes_endpoint_key="itron-west",
                    source_filename="itr_solar.xml",
                    partition_date_utc=datetime(2026, 6, 1, tzinfo=UTC),
                ),
                meter_assets=InMemoryMeterAssetSnapshot(solar_snaps),
            )
        )
    ).unwrap()
    assert out.manifest.silver_uri is not None
    assert out.manifest.quarantine_uri is not None
    silver_rows = _read_parquet_rows(out.manifest.silver_uri)
    solar_export_rows = [
        r
        for r in silver_rows
        if r["meter_serial"] == "ITR-SOL-01" and r["reading_kind"] == "ACTIVE_ENERGY_EXPORT"
    ]
    assert len(solar_export_rows) == 2
    q_rows = _read_parquet_rows(out.manifest.quarantine_uri)
    assert any(
        r["reason_code"] == QuarantineReasonCode.NEGATIVE_CONSUMPTION_VALUE.value for r in q_rows
    )


@pytest.mark.e2e
async def test_edge_case_7_temporal_reschedules_sap_429_retry_after_45_seconds() -> None:
    app, state = create_sap_isu_simulator_app(
        chaos_policy=ChaosPolicy(
            retry_after_seconds=45,
            scripted_sequence=(FaultMode.RATE_LIMIT_429, FaultMode.ALLOW),
        )
    )
    observed_retry_delays: list[float] = []
    attempt_timestamps: list[datetime] = []

    async with AsgiHttpClientAdapter(app) as http_client:
        sap = SapIsuErpConnector(
            base_url="http://simulator.local",
            http_client=http_client,
            delivery_executor=TwoPhaseDeliveryExecutor(ledger_repo=InMemoryDeliveryLedgerStore()),
            gem_repo=InMemoryGlobalEntityMapStore(),
        )
        now = datetime(2026, 6, 1, 10, 0, tzinfo=UTC)
        order = ServiceOrder.create(
            external_order_id="CIS-429-1",
            service_point_id="SP-429",
            order_type=ServiceOrderType.MOVE_IN,
            requested_at_utc=now,
        ).unwrap()

        async with await WorkflowEnvironment.start_time_skipping() as env:

            @activity.defn(name="sync_sap_with_retry_after")
            async def sync_sap_activity() -> str:
                attempt_timestamps.append(await env.get_current_time())
                res = await sap.sync_service_order(order, idempotency_key="sap:429:wf-1")
                if res.is_err:
                    err = res.unwrap_err()
                    delay_secs = err.retry_after_seconds or 1.0
                    observed_retry_delays.append(delay_secs)
                    raise ApplicationError(
                        err.message,
                        type=err.code,
                        non_retryable=not bool(err.retryable),
                        next_retry_delay=timedelta(seconds=delay_secs),
                    )
                return res.unwrap().external_entity_id or ""

            worker = Worker(
                env.client,
                task_queue="sap-retry-after-q",
                workflows=[_SapRetryAfterWorkflow],
                activities=[sync_sap_activity],
                workflow_runner=UnsandboxedWorkflowRunner(),
            )
            async with worker:
                sap_id = await env.client.execute_workflow(
                    _SapRetryAfterWorkflow.run,
                    id="wf-sap-429-retry-after",
                    task_queue="sap-retry-after-q",
                )

    assert sap_id == "SAP-SO-000001"
    assert observed_retry_delays == [45.0]
    assert len(attempt_timestamps) == 2
    assert (attempt_timestamps[1] - attempt_timestamps[0]).total_seconds() >= 45.0
    assert len(state.sap_requests_log) == 1


@pytest.mark.e2e
async def test_edge_case_8_zonos_dual_timestamps_tou_power_fail_revision_superseding(
    tmp_path: Path,
) -> None:
    storage = FileSystemObjectStorage(tmp_path / "zonos_store")
    coordinator = ProcessBronzeBatchCoordinator(
        storage=storage,
        parser_registry=default_vendor_parser_registry(),
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=ParquetSilverSink(storage),
        manifest_repo=InMemoryBatchManifestStore(),
    )
    asset = MeterAsset.create(
        meter_serial="ZON-MTR-01",
        iana_timezone="Asia/Kolkata",
        effective_from_utc=datetime(2025, 1, 1, tzinfo=UTC),
    ).unwrap()
    zon_snap = MeterAssetVeeSnapshot(
        meter_serial=asset.meter_serial,
        iana_timezone=asset.iana_timezone,
        effective_from_utc=asset.effective_from_utc,
    )

    captured = datetime(2026, 10, 31, 23, 59, tzinfo=UTC)
    max_demand = datetime(2026, 10, 7, 14, 15, tzinfo=UTC)
    payload = generate_zonos_profile_bytes(
        ZonosBillingProfileSpec(
            meter_serials=("ZON-MTR-01",),
            captured_at_utc=captured,
            max_demand_measured_at_utc=max_demand,
            tou_tier_count=8,
            revision=0,
            include_power_fail_bit=True,
            include_superseding_revision=True,
            corrupt_records=1,
        )
    )
    key = storage.build_partitioned_key(
        layer=StorageLayer.BRONZE,
        stream_name="zonos",
        batch_id="bat_zon_edge8",
        extension="json",
        partition_date_utc=datetime(2026, 10, 31, tzinfo=UTC),
    ).unwrap()
    bronze_uri = (await storage.put_bytes(key, payload)).unwrap()
    out = (
        await coordinator.execute(
            ProcessBronzeBatchCommand(
                bronze_uri=bronze_uri,
                context=BatchIngestContext(
                    batch_id="bat_zon_edge8",
                    hes_vendor=HesVendor.ZONOS,
                    hes_endpoint_key="zonos-in",
                    source_filename="zonos_profile.json",
                    partition_date_utc=datetime(2026, 10, 31, tzinfo=UTC),
                ),
                meter_assets=InMemoryMeterAssetSnapshot((zon_snap,)),
            )
        )
    ).unwrap()
    assert out.manifest.valid_row_count == 12
    assert out.manifest.duplicate_row_count == 12  # revision=1 superseded revision=0!
    assert out.manifest.quarantined_row_count == 1
    assert out.manifest.silver_uri is not None
    silver_rows = _read_parquet_rows(out.manifest.silver_uri)
    assert all(row["revision"] == 1 for row in silver_rows)
    obis_codes = {str(r["obis_code"]) for r in silver_rows}
    for tier in range(9):
        assert f"1-0:1.8.{tier}*255" in obis_codes
    assert "1-0:9.8.0*255" in obis_codes
    assert all(r["quality_flag"] == QualityFlag.VALIDATED.value for r in silver_rows)
    max_kw_rows = [r for r in silver_rows if r["obis_code"] == "1-0:1.6.0*255"]
    assert len(max_kw_rows) == 1
    assert max_kw_rows[0]["captured_at_utc"] == captured
    assert max_kw_rows[0]["measured_at_utc"] == max_demand


@pytest.mark.e2e
async def test_edge_case_8_zonos_power_fail_status_word_maps_to_power_fail_partial(
    tmp_path: Path,
) -> None:
    storage = FileSystemObjectStorage(tmp_path / "zonos_pf_store")
    coordinator = ProcessBronzeBatchCoordinator(
        storage=storage,
        parser_registry=default_vendor_parser_registry(),
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=ParquetSilverSink(storage),
        manifest_repo=InMemoryBatchManifestStore(),
    )
    asset = MeterAsset.create(
        meter_serial="ZON-PF-01",
        iana_timezone="Asia/Kolkata",
        effective_from_utc=datetime(2025, 1, 1, tzinfo=UTC),
    ).unwrap()
    zon_pf_snap = MeterAssetVeeSnapshot(
        meter_serial=asset.meter_serial,
        iana_timezone=asset.iana_timezone,
        effective_from_utc=asset.effective_from_utc,
    )
    payload = generate_zonos_profile_bytes(
        ZonosBillingProfileSpec(
            meter_serials=("ZON-PF-01",),
            tou_tier_count=8,
            revision=0,
            include_power_fail_bit=True,
            include_superseding_revision=False,
        )
    )
    key = storage.build_partitioned_key(
        layer=StorageLayer.BRONZE,
        stream_name="zonos",
        batch_id="bat_zon_pf",
        extension="json",
        partition_date_utc=datetime(2026, 10, 31, tzinfo=UTC),
    ).unwrap()
    bronze_uri = (await storage.put_bytes(key, payload)).unwrap()
    out = (
        await coordinator.execute(
            ProcessBronzeBatchCommand(
                bronze_uri=bronze_uri,
                context=BatchIngestContext(
                    batch_id="bat_zon_pf",
                    hes_vendor=HesVendor.ZONOS,
                    hes_endpoint_key="zonos-in",
                    source_filename="zonos_pf.json",
                    partition_date_utc=datetime(2026, 10, 31, tzinfo=UTC),
                ),
                meter_assets=InMemoryMeterAssetSnapshot((zon_pf_snap,)),
            )
        )
    ).unwrap()
    assert out.manifest.valid_row_count == 12
    assert out.manifest.silver_uri is not None
    silver_rows = _read_parquet_rows(out.manifest.silver_uri)
    assert all(r["quality_flag"] == QualityFlag.POWER_FAIL_PARTIAL.value for r in silver_rows)


@pytest.mark.e2e
async def test_edge_case_9_scd2_meter_swap_backfill_applies_historical_multipliers(
    tmp_path: Path,
) -> None:
    storage = FileSystemObjectStorage(tmp_path / "scd2_store")
    coordinator = ProcessBronzeBatchCoordinator(
        storage=storage,
        parser_registry=default_vendor_parser_registry(),
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=ParquetSilverSink(storage),
        manifest_repo=InMemoryBatchManifestStore(),
    )
    t_oct1 = datetime(2026, 10, 1, 0, 0, tzinfo=UTC)
    t_oct15 = datetime(2026, 10, 15, 0, 0, tzinfo=UTC)
    meter_v1 = MeterAssetVeeSnapshot(
        meter_serial="MTR-SWAP-A",
        iana_timezone="America/Chicago",
        effective_from_utc=t_oct1,
        effective_to_utc=t_oct15,
        service_point_code="SP-100",
        multiplier=Decimal("1"),
    )
    meter_v2 = MeterAssetVeeSnapshot(
        meter_serial="MTR-SWAP-A",
        iana_timezone="America/Chicago",
        effective_from_utc=t_oct15,
        effective_to_utc=None,
        service_point_code="SP-100",
        multiplier=Decimal("40"),
    )
    csv_text = (
        "meter_serial,service_point_id,reading_timestamp,interval_minutes,kwh_delivered,quality_flag,unit\n"
        "MTR-SWAP-A,SP-100,2026-10-10T12:00:00+00:00,15,2.000,VALID,kWh\n"
        "MTR-SWAP-A,SP-100,2026-10-20T12:00:00+00:00,15,2.000,VALID,kWh\n"
    )
    key = storage.build_partitioned_key(
        layer=StorageLayer.BRONZE,
        stream_name="landis_gyr",
        batch_id="bat_scd2_swap",
        extension="csv",
        partition_date_utc=t_oct15,
    ).unwrap()
    bronze_uri = (await storage.put_bytes(key, csv_text.encode("utf-8"))).unwrap()
    out = (
        await coordinator.execute(
            ProcessBronzeBatchCommand(
                bronze_uri=bronze_uri,
                context=BatchIngestContext(
                    batch_id="bat_scd2_swap",
                    hes_vendor=HesVendor.LANDIS_GYR,
                    hes_endpoint_key="hes-east",
                    source_filename="scd2.csv",
                    partition_date_utc=t_oct15,
                ),
                meter_assets=InMemoryMeterAssetSnapshot((meter_v1, meter_v2)),
            )
        )
    ).unwrap()
    assert out.manifest.valid_row_count == 2
    assert out.manifest.silver_uri is not None
    rows = sorted(
        _read_parquet_rows(out.manifest.silver_uri), key=lambda r: str(r["measured_at_utc"])
    )
    assert Decimal(str(rows[0]["value"])) == Decimal("2.000000")
    assert Decimal(str(rows[1]["value"])) == Decimal("80.000000")


@pytest.mark.e2e
async def test_edge_case_10_4h_feeder_escalation_sweep_skips_resolved_outages() -> None:
    meter_event_store = InMemoryMeterEventStore()
    t_detected = datetime(2026, 6, 1, 8, 0, tzinfo=UTC)
    t_sweep = t_detected + timedelta(hours=5)

    events = [
        InboundMeterEvent(
            external_event_id=f"EXT-F1-{i}",
            meter_serial=f"M-F1-{i}",
            hes_vendor="landis_gyr",
            event_category=MeterEventCategory.OUTAGE,
            detected_at_utc=t_detected,
            severity=MeterEventSeverity.FEEDER,
            feeder_id="FDR-1",
        )
        for i in range(4)
    ] + [
        InboundMeterEvent(
            external_event_id=f"EXT-F2-{i}",
            meter_serial=f"M-F2-{i}",
            hes_vendor="itron",
            event_category=MeterEventCategory.OUTAGE,
            detected_at_utc=t_detected,
            severity=MeterEventSeverity.FEEDER,
            feeder_id="FDR-2",
        )
        for i in range(2)
    ]
    (
        await meter_event_store.bulk_upsert([MeterEvent.from_inbound(e).unwrap() for e in events])
    ).unwrap()

    (
        await meter_event_store.mark_resolved(
            external_event_id="EXT-F1-0",
            resolved_at_utc=t_detected + timedelta(hours=2),
        )
    ).unwrap()

    oms_app, oms_state = create_oms_core_simulator_app()
    async with AsgiHttpClientAdapter(oms_app) as oms_http:
        oms_pub = OmsHttpPublisher(
            endpoint_url="http://simulator.local/oms/v1/outages",
            http_client=oms_http,
            delivery_executor=TwoPhaseDeliveryExecutor(ledger_repo=InMemoryDeliveryLedgerStore()),
        )
        esc_acts = OutageEscalationActivities(
            meter_event_repo=meter_event_store,
            oms_publisher=oms_pub,
            clock=lambda: t_sweep,
        )
        async with await WorkflowEnvironment.start_time_skipping() as env:
            worker = build_critical_worker(
                client=env.client,
                activity_handlers=(esc_acts,),
                workflow_catalog=WorkflowCatalog.from_workflows((OutageEscalationSweepWorkflow,)),
                passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
            )
            async with worker:
                summary = await env.client.execute_workflow(
                    OutageEscalationSweepWorkflow.run,
                    OutageEscalationSweepInput(
                        escalation_threshold_seconds=14_400,
                        batch_limit=100,
                        max_chunks_per_run=5,
                    ),
                    id="wf-edge-case-10-4h-sweep",
                    task_queue=WorkflowTaskQueue.CRITICAL.value,
                )

    assert summary.total_claimed == 5
    assert summary.total_feeder_groups == 2
    assert oms_state.total_oms_outages_received == 5
    assert len(oms_state.oms_batches) == 2
    resolved_rec = await meter_event_store.get_by_external_id("EXT-F1-0")
    assert resolved_rec is not None and resolved_rec.status is MeterEventStatus.RESOLVED
    escalated_rec = await meter_event_store.get_by_external_id("EXT-F1-1")
    assert escalated_rec is not None and escalated_rec.status is MeterEventStatus.ESCALATED
