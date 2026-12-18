"""Round-trip integration tests for Landis+Gyr, Itron, ZONOS, and Siemens HES simulators."""

from __future__ import annotations

import io
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from delivery_ledger.executor import TwoPhaseDeliveryExecutor
from energy.entities.models import (
    BatchStatus,
    DeviceCommandType,
    HesVendor,
    MeterAssetVeeSnapshot,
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
from energy.normalizers.parsers import (
    ItronOpenWayParser,
    LandisGyrParser,
    SiemensEnergyIpParser,
    ZonosProfileParser,
    default_vendor_parser_registry,
)
from energy.workflows.gateways.hes import (
    ItronOpenWayHesConnector,
    LandisGyrHesConnector,
    SiemensEnergyIpHesConnector,
    ZonosHesConnector,
)
from energy.workflows.gateways.ports.outbound import (
    DeviceControlCommand,
    HesSliceDispatchSpec,
)
from http_client import SoapVersion
from http_client.soap import (
    SoapMtlsClient,
    WsSecurityPasswordMode,
    WsSecurityUsernameToken,
)
from simulators.common import (
    AsgiHttpClientAdapter,
    ChaosPolicy,
    ErrorInjectionProfile,
    FaultMode,
    IntervalGenerationSpec,
    MeterFleetSpec,
    build_meter_fleet,
)
from simulators.hes.itron import create_itron_simulator_app, generate_multispeak_xml_bytes
from simulators.hes.landis_gyr import create_landis_simulator_app, generate_cmep_csv_bytes
from simulators.hes.siemens import create_siemens_simulator_app, generate_energyip_ndjson_bytes
from simulators.hes.zonos import (
    ZonosBillingProfileSpec,
    create_zonos_simulator_app,
    iter_zonos_profile_chunks,
)
from simulators.outage_burst_bench import InMemoryBatchManifestStore, InMemoryDeliveryLedgerStore
from storage import StorageLayer
from storage.adapters.filesystem import FileSystemObjectStorage


@pytest.mark.integration
async def test_landis_sim_connector_recovers_from_429_drops_bronze_csv(
    tmp_path: Path,
) -> None:
    storage = FileSystemObjectStorage(tmp_path / "obj")
    app, state = create_landis_simulator_app(
        chaos_policy=ChaosPolicy(
            retry_after_seconds=45,
            scripted_sequence=(FaultMode.RATE_LIMIT_429, FaultMode.ALLOW),
        ),
        bronze_storage=storage,
    )
    async with AsgiHttpClientAdapter(app) as http_client:
        connector = LandisGyrHesConnector(
            base_url="http://simulator.local",
            http_client=http_client,
            delivery_executor=TwoPhaseDeliveryExecutor(ledger_repo=InMemoryDeliveryLedgerStore()),
        )
        assets = build_meter_fleet(MeterFleetSpec(meter_count=4, hes_vendor=HesVendor.LANDIS_GYR))
        slice_spec = HesSliceDispatchSpec(
            slice_id="slc_lg_01",
            job_id="ext_lg_01",
            correlation_id="corr_lg_01",
            hes_vendor=HesVendor.LANDIS_GYR.value,
            hes_endpoint_key="hes-east-01",
            meter_serials=tuple(a.meter_serial for a in assets),
            range_start_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
            range_end_utc=datetime(2026, 6, 1, 1, 0, tzinfo=UTC),
        )

        first_res = await connector.dispatch_interval_extract(slice_spec)
        assert first_res.is_err
        err = first_res.unwrap_err()
        assert err.retryable is True
        assert err.retry_after_seconds == 45.0

        second_res = await connector.dispatch_interval_extract(slice_spec)
        assert second_res.is_ok
        assert second_res.unwrap().external_request_id == "lg-ext-000001"
        assert state.extract_requests[0].dropped_bronze_uri is not None

        third_res = await connector.dispatch_interval_extract(slice_spec)
        assert third_res.is_ok
        assert third_res.unwrap().was_idempotent_replay is True
        assert state.duplicate_delivery_attempts == 0

        cmd_res = await connector.send_device_command(
            DeviceControlCommand(
                command_id="cmd_lg_1",
                correlation_id="corr_cmd_1",
                hes_vendor=HesVendor.LANDIS_GYR.value,
                hes_endpoint_key="hes-east-01",
                meter_serial=assets[0].meter_serial,
                hes_device_id=f"DEV-{assets[0].meter_serial}",
                command_type=DeviceCommandType.REMOTE_DISCONNECT,
                requested_at_utc=datetime(2026, 6, 1, 2, 0, tzinfo=UTC),
                reason="MOVE_OUT",
            )
        )
        assert cmd_res.is_ok
        assert len(state.command_requests) == 1
        stats_resp = (await http_client.request("GET", "http://simulator.local/sim/stats")).unwrap()
        assert stats_resp.status_code == 200


@pytest.mark.integration
async def test_landis_sim_rejects_malformed_json_cwe22_slice_id_invalid_time_range() -> None:
    app, _state = create_landis_simulator_app()
    async with AsgiHttpClientAdapter(app) as http_client:
        bad_json = (
            await http_client.request(
                "POST", "http://simulator.local/api/v1/intervals/extract", content=b"{bad"
            )
        ).unwrap()
        assert bad_json.status_code == 400

        naive_ts = (
            await http_client.request(
                "POST",
                "http://simulator.local/api/v1/intervals/extract",
                json_body={"startTimeUtc": "2026-06-01T00:00:00"},
            )
        ).unwrap()
        assert naive_ts.status_code == 400

        traversal = (
            await http_client.request(
                "POST",
                "http://simulator.local/api/v1/intervals/extract",
                json_body={"sliceId": "../../etc/passwd"},
            )
        ).unwrap()
        assert traversal.status_code == 400

        inverted_range = (
            await http_client.request(
                "POST",
                "http://simulator.local/api/v1/intervals/extract",
                json_body={
                    "sliceId": "slc_inv",
                    "startTimeUtc": "2026-06-02T00:00:00+00:00",
                    "endTimeUtc": "2026-06-01T00:00:00+00:00",
                },
            )
        ).unwrap()
        assert inverted_range.status_code == 400


@pytest.mark.integration
async def test_landis_cmep_generator_quarantines_all_injected_edge_cases(tmp_path: Path) -> None:
    storage = FileSystemObjectStorage(tmp_path / "lg_vee")
    assets = build_meter_fleet(MeterFleetSpec(meter_count=4, hes_vendor=HesVendor.LANDIS_GYR))
    gen_csv = generate_cmep_csv_bytes(
        IntervalGenerationSpec(
            meter_serials=tuple(a.meter_serial for a in assets),
            start_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
            intervals_per_meter=4,
            include_solar_export=True,
            solar_meter_serials=frozenset(
                a.meter_serial for a in assets if a.is_solar_bidirectional
            ),
            error_injection=ErrorInjectionProfile(
                corrupt_rows=2,
                unknown_meter_rows=2,
                negative_non_solar_rows=1,
                impossible_dst_rows=1,
                ambiguous_dst_rows=1,
                register_rollover_pairs=1,
            ),
        )
    )
    key = storage.build_partitioned_key(
        layer=StorageLayer.BRONZE,
        stream_name="landis_gyr",
        batch_id="bat_lg_vee",
        extension="csv",
        partition_date_utc=datetime(2026, 6, 1, tzinfo=UTC),
    ).unwrap()
    bronze_uri = (await storage.put_bytes(key, gen_csv, content_type="text/csv")).unwrap()

    coordinator = ProcessBronzeBatchCoordinator(
        storage=storage,
        parser_registry=default_vendor_parser_registry(),
        pre_vee_engine=PolarsPreVeeEngine(),
        silver_sink=ParquetSilverSink(storage),
        manifest_repo=InMemoryBatchManifestStore(),
    )
    out = (
        await coordinator.execute(
            ProcessBronzeBatchCommand(
                bronze_uri=bronze_uri,
                context=BatchIngestContext(
                    batch_id="bat_lg_vee",
                    hes_vendor=HesVendor.LANDIS_GYR,
                    hes_endpoint_key="hes-east-01",
                    source_filename="bat_lg_vee.csv",
                    partition_date_utc=datetime(2026, 6, 1, tzinfo=UTC),
                ),
                meter_assets=InMemoryMeterAssetSnapshot(
                    tuple(
                        MeterAssetVeeSnapshot(
                            meter_serial=a.meter_serial,
                            iana_timezone=a.iana_timezone,
                            effective_from_utc=a.effective_from_utc,
                            effective_to_utc=a.effective_to_utc,
                            service_point_code=a.service_point_code,
                            multiplier=a.multiplier,
                            register_digits=a.register_digits,
                            is_solar_bidirectional=a.is_solar_bidirectional,
                        )
                        for a in assets
                    )
                ),
                vee_policy=VeePolicy(
                    dst_ambiguous_policy=DstAmbiguousPolicy.QUARANTINE_MISSING_OFFSET
                ),
            )
        )
    ).unwrap()
    assert out.manifest.status is BatchStatus.NORMALIZED
    assert out.manifest.quarantined_row_count == 7
    assert out.manifest.is_zero_loss_balanced


@pytest.mark.integration
def test_landis_cmep_generator_parses_daily_billing_rollover_pairs() -> None:
    lg_bytes = generate_cmep_csv_bytes(
        IntervalGenerationSpec(
            meter_serials=("LG-001",),
            start_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
            intervals_per_meter=2,
            error_injection=ErrorInjectionProfile(register_rollover_pairs=1),
        )
    )
    ctx = BatchIngestContext(
        batch_id="bat_lg_roll",
        hes_vendor=HesVendor.LANDIS_GYR,
        hes_endpoint_key="hes-east-01",
        source_filename="landis.csv",
    )
    lg_batches = list(LandisGyrParser().parse_stream(io.BytesIO(lg_bytes), ctx).unwrap())
    assert sum(b.num_rows for b in lg_batches) == 4


@pytest.mark.integration
async def test_itron_soap_simulator_validates_ws_security_drops_bronze_xml(tmp_path: Path) -> None:
    expected_wsse = WsSecurityUsernameToken(
        username="utility-ops",
        password="test-password-123",
        password_mode=WsSecurityPasswordMode.PASSWORD_DIGEST,
    )
    storage = FileSystemObjectStorage(tmp_path / "itron_obj")
    app, state = create_itron_simulator_app(
        chaos_policy=ChaosPolicy(
            scripted_sequence=(FaultMode.VENDOR_ERROR, FaultMode.ALLOW, FaultMode.ALLOW)
        ),
        expected_ws_security=expected_wsse,
        bronze_storage=storage,
    )
    async with AsgiHttpClientAdapter(app) as http_client:
        soap_client = SoapMtlsClient(
            http_client=http_client,
            soap_version=SoapVersion.SOAP_1_2,
            ws_security=expected_wsse,
        )
        connector = ItronOpenWayHesConnector(
            endpoint_url="http://simulator.local/multispeak/mr",
            soap_client=soap_client,
            delivery_executor=TwoPhaseDeliveryExecutor(ledger_repo=InMemoryDeliveryLedgerStore()),
        )

        err_res = await connector.dispatch_interval_extract(
            HesSliceDispatchSpec(
                slice_id="slc_itr_01",
                job_id="ext_itr_01",
                correlation_id="corr_itr_01",
                hes_vendor=HesVendor.ITRON.value,
                hes_endpoint_key="itron-west",
                meter_serials=("ITR-001", "ITR-002"),
                range_start_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
                range_end_utc=datetime(2026, 6, 1, 1, 0, tzinfo=UTC),
            )
        )
        assert err_res.is_err
        assert err_res.unwrap_err().code == "HES_ITRON_MULTISPEAK_ERROR"

        ok_res = await connector.dispatch_interval_extract(
            HesSliceDispatchSpec(
                slice_id="slc_itr_02",
                job_id="ext_itr_01",
                correlation_id="corr_itr_02",
                hes_vendor=HesVendor.ITRON.value,
                hes_endpoint_key="itron-west",
                meter_serials=("ITR-001", "ITR-002"),
                range_start_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
                range_end_utc=datetime(2026, 6, 1, 1, 0, tzinfo=UTC),
            )
        )
        assert ok_res.is_ok
        assert state.operations[0].had_ws_security is True
        assert state.operations[0].dropped_bronze_uri is not None

        cmd_res = await connector.send_device_command(
            DeviceControlCommand(
                command_id="cmd_itr_1",
                correlation_id="corr_cmd_itr",
                hes_vendor=HesVendor.ITRON.value,
                hes_endpoint_key="itron-west",
                meter_serial="ITR-001",
                hes_device_id="DEV-ITR-1",
                command_type=DeviceCommandType.REMOTE_RECONNECT,
                requested_at_utc=datetime(2026, 6, 1, 2, 0, tzinfo=UTC),
                reason="PAYMENT_POSTED",
            )
        )
        assert cmd_res.is_ok


@pytest.mark.integration
async def test_itron_soap_simulator_enforces_xxe_wsse_header_cwe22_guards() -> None:
    expected_wsse = WsSecurityUsernameToken(
        username="utility-ops",
        password="test-password-123",
        password_mode=WsSecurityPasswordMode.PASSWORD_DIGEST,
    )
    app, _state = create_itron_simulator_app(expected_ws_security=expected_wsse)
    async with AsgiHttpClientAdapter(app) as http_client:
        # Empty <wsse:Security/> -> 401 SOAP 1.1 Fault
        empty_wsse = (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/" '
            b'xmlns:wsse="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd">'
            b"<soap:Header><wsse:Security/></soap:Header>"
            b"<soap:Body><Op/></soap:Body></soap:Envelope>"
        )
        r_empty = (
            await http_client.request(
                "POST",
                "http://simulator.local/multispeak/mr",
                headers={"Content-Type": "text/xml; charset=utf-8"},
                content=empty_wsse,
            )
        ).unwrap()
        assert r_empty.status_code == 401
        assert b"<faultcode>soap:Client</faultcode>" in r_empty.body_bytes

        # Naive wsu:Timestamp -> 401 (not 500)
        naive_ts_wsse = (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<soap:Envelope xmlns:soap="http://www.w3.org/2003/05/soap-envelope" '
            b'xmlns:wsse="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd" '
            b'xmlns:wsu="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-utility-1.0.xsd">'
            b"<soap:Header><wsse:Security>"
            b"<wsu:Timestamp><wsu:Created>2026-06-01T00:00:00</wsu:Created>"
            b"<wsu:Expires>2026-06-01T00:05:00</wsu:Expires></wsu:Timestamp>"
            b"<wsse:UsernameToken><wsse:Username>utility-ops</wsse:Username>"
            b"<wsse:Password>test-password-123</wsse:Password></wsse:UsernameToken>"
            b"</wsse:Security></soap:Header><soap:Body><Op/></soap:Body></soap:Envelope>"
        )
        r_naive_ts = (
            await http_client.request(
                "POST", "http://simulator.local/multispeak/mr", content=naive_ts_wsse
            )
        ).unwrap()
        assert r_naive_ts.status_code == 401

        # DOCTYPE / XXE declaration -> 400
        dtd_xml = b'<!DOCTYPE foo [<!ENTITY xxe "bad">]><soap:Envelope xmlns:soap="http://www.w3.org/2003/05/soap-envelope"><soap:Body/></soap:Envelope>'
        r_dtd = (
            await http_client.request(
                "POST", "http://simulator.local/multispeak/mr", content=dtd_xml
            )
        ).unwrap()
        assert r_dtd.status_code == 400

        # Non-Envelope XML root -> 400
        r_root = (
            await http_client.request(
                "POST", "http://simulator.local/multispeak/mr", content=b"<NotEnvelope/>"
            )
        ).unwrap()
        assert r_root.status_code == 400

    # CWE-22 traversal sliceID & naive startTime -> 400 SOAP Fault
    open_app, _open_state = create_itron_simulator_app()
    async with AsgiHttpClientAdapter(open_app) as open_client:
        trav_soap = (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<soap:Envelope xmlns:soap="http://www.w3.org/2003/05/soap-envelope">'
            b"<soap:Body><InitiateMeterReadByMeterIDs>"
            b"<sliceID>../escape</sliceID><meterID>M1</meterID>"
            b"</InitiateMeterReadByMeterIDs></soap:Body></soap:Envelope>"
        )
        r_trav = (
            await open_client.request(
                "POST", "http://simulator.local/multispeak/mr", content=trav_soap
            )
        ).unwrap()
        assert r_trav.status_code == 400

        naive_start_soap = (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<soap:Envelope xmlns:soap="http://www.w3.org/2003/05/soap-envelope">'
            b"<soap:Body><InitiateMeterReadByMeterIDs>"
            b"<sliceID>slc_ok</sliceID><startTime>2026-06-01T00:00:00</startTime>"
            b"</InitiateMeterReadByMeterIDs></soap:Body></soap:Envelope>"
        )
        r_start = (
            await open_client.request(
                "POST", "http://simulator.local/multispeak/mr", content=naive_start_soap
            )
        ).unwrap()
        assert r_start.status_code == 400


@pytest.mark.integration
def test_itron_multispeak_xml_generator_parses_all_injected_rows() -> None:
    xml_bytes = generate_multispeak_xml_bytes(
        IntervalGenerationSpec(
            meter_serials=("ITR-001", "ITR-002"),
            start_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
            intervals_per_meter=3,
            include_solar_export=True,
            solar_meter_serials=frozenset({"ITR-001"}),
            error_injection=ErrorInjectionProfile(
                corrupt_rows=1,
                unknown_meter_rows=1,
                negative_non_solar_rows=1,
                impossible_dst_rows=1,
                ambiguous_dst_rows=1,
                register_rollover_pairs=1,
            ),
        )
    )
    ctx = BatchIngestContext(
        batch_id="bat_itr_xml",
        hes_vendor=HesVendor.ITRON,
        hes_endpoint_key="itron-west",
        source_filename="itr.xml",
    )
    batches = list(ItronOpenWayParser().parse_stream(io.BytesIO(xml_bytes), ctx).unwrap())
    assert sum(b.num_rows for b in batches) == 16


@pytest.mark.integration
async def test_zonos_sim_connector_dispatches_extracts_commands() -> None:
    app, state = create_zonos_simulator_app()
    async with AsgiHttpClientAdapter(app) as http_client:
        connector = ZonosHesConnector(
            base_url="http://simulator.local",
            http_client=http_client,
            delivery_executor=TwoPhaseDeliveryExecutor(ledger_repo=InMemoryDeliveryLedgerStore()),
        )
        extract_res = await connector.dispatch_interval_extract(
            HesSliceDispatchSpec(
                slice_id="slc_zon_01",
                job_id="ext_zon_01",
                correlation_id="corr_zon_01",
                hes_vendor=HesVendor.ZONOS.value,
                hes_endpoint_key="zonos-india",
                meter_serials=("ZON-001", "ZON-002"),
                range_start_utc=datetime(2026, 10, 1, 0, 0, tzinfo=UTC),
                range_end_utc=datetime(2026, 10, 31, 23, 59, tzinfo=UTC),
            )
        )
        assert extract_res.is_ok
        assert len(state.extract_requests) == 1

        cmd_res = await connector.send_device_command(
            DeviceControlCommand(
                command_id="cmd_zon_1",
                correlation_id="corr_zon_cmd",
                hes_vendor=HesVendor.ZONOS.value,
                hes_endpoint_key="zonos-india",
                meter_serial="ZON-001",
                hes_device_id="DEV-ZON-1",
                command_type=DeviceCommandType.PING,
                requested_at_utc=datetime(2026, 10, 31, 12, 0, tzinfo=UTC),
                reason="HEALTH_CHECK",
            )
        )
        assert cmd_res.is_ok


@pytest.mark.integration
def test_zonos_profile_generator_streams_multiple_chunks_for_parser() -> None:
    chunks = list(
        iter_zonos_profile_chunks(
            ZonosBillingProfileSpec(
                meter_serials=("ZON-001", "ZON-002"),
                tou_tier_count=8,
                include_power_fail_bit=True,
                include_superseding_revision=True,
                corrupt_records=1,
            ),
            records_per_chunk=1,
        )
    )
    assert len(chunks) >= 5
    profile_bytes = b"".join(chunks)
    ctx = BatchIngestContext(
        batch_id="bat_zon_01",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos-india",
        source_filename="zonos.json",
    )
    batches = list(ZonosProfileParser().parse_stream(io.BytesIO(profile_bytes), ctx).unwrap())
    # 2 meters * 2 revisions * 12 registers + 1 corrupt = 49 rows
    assert sum(b.num_rows for b in batches) == 49


@pytest.mark.integration
async def test_siemens_sim_connector_dispatches_extracts_commands() -> None:
    app, state = create_siemens_simulator_app()
    async with AsgiHttpClientAdapter(app) as http_client:
        connector = SiemensEnergyIpHesConnector(
            base_url="http://simulator.local",
            http_client=http_client,
            delivery_executor=TwoPhaseDeliveryExecutor(ledger_repo=InMemoryDeliveryLedgerStore()),
        )
        extract_res = await connector.dispatch_interval_extract(
            HesSliceDispatchSpec(
                slice_id="slc_sie_01",
                job_id="ext_sie_01",
                correlation_id="corr_sie_01",
                hes_vendor=HesVendor.SIEMENS.value,
                hes_endpoint_key="siemens-eu",
                meter_serials=("SIE-001",),
                range_start_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
                range_end_utc=datetime(2026, 6, 1, 0, 45, tzinfo=UTC),
            )
        )
        assert extract_res.is_ok
        assert len(state.extract_requests) == 1

        cmd_res = await connector.send_device_command(
            DeviceControlCommand(
                command_id="cmd_sie_1",
                correlation_id="corr_sie_cmd",
                hes_vendor=HesVendor.SIEMENS.value,
                hes_endpoint_key="siemens-eu",
                meter_serial="SIE-001",
                hes_device_id="DEV-SIE-1",
                command_type=DeviceCommandType.REMOTE_DISCONNECT,
                requested_at_utc=datetime(2026, 6, 1, 1, 0, tzinfo=UTC) + timedelta(minutes=5),
                reason="SAFETY",
            )
        )
        assert cmd_res.is_ok


@pytest.mark.integration
def test_siemens_ndjson_generator_parses_wh_scaling_dst_rollover() -> None:
    ndjson_bytes = generate_energyip_ndjson_bytes(
        IntervalGenerationSpec(
            meter_serials=("SIE-001", "SIE-002"),
            start_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
            intervals_per_meter=4,
            include_solar_export=True,
            solar_meter_serials=frozenset({"SIE-001"}),
            error_injection=ErrorInjectionProfile(
                unknown_meter_rows=1,
                negative_non_solar_rows=1,
                impossible_dst_rows=1,
                ambiguous_dst_rows=1,
                register_rollover_pairs=1,
                corrupt_rows=1,
            ),
        ),
        use_wh_units=True,
    )
    ctx = BatchIngestContext(
        batch_id="bat_sie_01",
        hes_vendor=HesVendor.SIEMENS,
        hes_endpoint_key="siemens-eu",
        source_filename="siemens.ndjson",
    )
    batches = list(SiemensEnergyIpParser().parse_stream(io.BytesIO(ndjson_bytes), ctx).unwrap())
    # 2 meters * 4 delivered + 4 solar export + 1 unk + 1 neg + 1 imp_dst + 1 amb_dst + 2 rollover + 1 corrupt = 19
    assert sum(b.num_rows for b in batches) == 19


@pytest.mark.unit
def test_interval_generators_reject_negative_non_solar_when_all_meters_solar() -> None:
    all_solar_spec = IntervalGenerationSpec(
        meter_serials=("SOL-1",),
        start_utc=datetime(2026, 6, 1, 0, 0, tzinfo=UTC),
        intervals_per_meter=1,
        solar_meter_serials=frozenset({"SOL-1"}),
        error_injection=ErrorInjectionProfile(negative_non_solar_rows=1),
    )
    with pytest.raises(ValueError, match="negative_non_solar_rows"):
        generate_cmep_csv_bytes(all_solar_spec)
    with pytest.raises(ValueError, match="negative_non_solar_rows"):
        generate_multispeak_xml_bytes(all_solar_spec)
    with pytest.raises(ValueError, match="negative_non_solar_rows"):
        generate_energyip_ndjson_bytes(all_solar_spec)
