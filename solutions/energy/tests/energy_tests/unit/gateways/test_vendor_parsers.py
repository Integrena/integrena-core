"""Unit tests for BinaryIO streaming vendor HES parser connectors & security regressions."""

from __future__ import annotations

import io
import json
from collections.abc import Iterator
from typing import BinaryIO

import pyarrow as pa
import pytest

from energy.entities.models import (
    HesVendor,
    ProfileType,
    QualityFlag,
)
from energy.logic.vee.ports import BatchIngestContext
from energy.logic.vee.schemas import (
    RAW_PARSED_SCHEMA,
    table_to_parquet_bytes,
)
from energy.normalizers.parsers import (
    GENERIC_VENDOR_KEY,
    CanonicalGenericParser,
    ItronOpenWayParser,
    LandisGyrParser,
    SiemensEnergyIpParser,
    ZonosProfileParser,
    default_vendor_parser_registry,
)
from seedwork import DomainError, Result


class _CustomSensusParser:
    @property
    def vendor_key(self) -> str:
        return HesVendor.SENSUS.value

    def parse_stream(
        self,
        stream: BinaryIO,
        context: BatchIngestContext,
        *,
        chunk_size: int = 50_000,
    ) -> Result[Iterator[pa.RecordBatch], DomainError]:
        _ = (stream, context, chunk_size)
        return Result.ok(iter(()))


class _NonSeekableBytes(io.BytesIO):
    def seekable(self) -> bool:
        return False


@pytest.mark.unit
def test_default_vendor_parser_registry_resolves_all_builtin_vendors() -> None:
    registry = default_vendor_parser_registry()
    for vendor in (
        HesVendor.ZONOS,
        HesVendor.LANDIS_GYR,
        HesVendor.ITRON,
        HesVendor.SIEMENS,
        GENERIC_VENDOR_KEY,
    ):
        assert registry.resolve(vendor).is_ok
    assert registry.resolve("unknown_hes").unwrap_err().code == "UNSUPPORTED_HES_VENDOR"


@pytest.mark.unit
def test_default_vendor_parser_registry_supports_open_closed_extension() -> None:
    registry = default_vendor_parser_registry()
    assert registry.register(_CustomSensusParser()).is_ok
    assert registry.resolve(HesVendor.SENSUS).is_ok
    dup = registry.register(_CustomSensusParser())
    assert dup.is_err
    assert dup.unwrap_err().code == "DUPLICATE_VENDOR_KEY"


@pytest.mark.unit
def test_zonos_parser_handles_multi_envelope_multibyte_utf8_without_data_loss() -> None:
    payload_obj = [
        {
            "success": True,
            "note": "Café résumé ₹100 µWh",
            "value": [
                {
                    "capturedAt": "2026-10-31T23:59:59+05:30",
                    "readingReason": 0,
                    "statusWord": 0,
                    "dataSource": 0,
                    "revision": 1,
                    "meteredValues": [
                        {
                            "registerId": "1-0:1.8.0*255",
                            "value": 0.0,
                            "unit": "kWh",
                            "measuredAt": "2026-10-31T23:59:59+05:30",
                        }
                    ],
                    "tags": {"meterSerial": "MTR-UTF8-1", "value": "decoy-nested-key"},
                }
            ],
        },
        {
            "success": True,
            "value": [
                {
                    "capturedAt": "2026-10-31T23:59:59+05:30",
                    "readingReason": 1,
                    "statusWord": 0,
                    "dataSource": 2,
                    "revision": 0,
                    "meteredValues": [
                        {
                            "registerId": "1-0:1.6.0*255",
                            "value": 8.42,
                            "unit": "kW",
                            "measuredAt": "2026-10-19T19:30:00+05:30",
                        }
                    ],
                    "tags": {"meterSerial": "MTR-UTF8-2"},
                }
            ],
        },
    ]
    raw_bytes = json.dumps(payload_obj, ensure_ascii=False, indent=2).encode("utf-8")
    ctx = BatchIngestContext(
        batch_id="ig_bat_z_utf8",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="zonos_utf8.json",
        default_profile_type=ProfileType.MONTHLY_BILLING,
    )

    batches = list(
        ZonosProfileParser().parse_stream(io.BytesIO(raw_bytes), ctx, chunk_size=1).unwrap()
    )
    table = pa.Table.from_batches(batches, schema=RAW_PARSED_SCHEMA)
    rows = table.to_pylist()

    assert [r["meter_serial"] for r in rows] == ["MTR-UTF8-1", "MTR-UTF8-2"]
    assert rows[0]["raw_value"] == "0.0"
    assert rows[0]["reading_reason"] == 0
    assert rows[0]["data_source"] == 0
    assert rows[0]["interval_minutes"] is None
    assert rows[1]["raw_measured_at"] == "2026-10-19T19:30:00+05:30"

    for row, expected_serial in zip(rows, ("MTR-UTF8-1", "MTR-UTF8-2"), strict=True):
        snippet = raw_bytes[
            row["raw_byte_offset"] : row["raw_byte_offset"] + row["raw_byte_length"]
        ]
        parsed = json.loads(snippet.decode("utf-8"))
        assert parsed["tags"]["meterSerial"] == expected_serial


@pytest.mark.unit
def test_zonos_parser_quarantines_malformed_envelopes_direct_records() -> None:
    ctx = BatchIngestContext(
        batch_id="ig_bat_z_edge",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="zonos_edge.json",
        default_meter_serial="MTR-FALLBACK",
    )
    payload = json.dumps(
        [
            "not-an-object",
            {"success": False, "value": []},
            {"success": True, "value": "not-a-list"},
            {
                "capturedAt": "2026-10-31T23:59:59Z",
                "statusWord": 0x08,
                "revision": 0,
                "meteredValues": [
                    "bad-mv",
                    {
                        "registerId": "1-0:1.8.0*255",
                        "value": 5.5,
                        "unit": "kWh",
                    },
                ],
                "tags": {"servicePointId": "SP-Z1"},
            },
            {
                "capturedAt": "2026-10-31T23:59:59Z",
                "meteredValues": [],
            },
        ]
    ).encode("utf-8")
    tbl = pa.Table.from_batches(
        list(ZonosProfileParser().parse_stream(io.BytesIO(payload), ctx).unwrap()),
        schema=RAW_PARSED_SCHEMA,
    )
    rows = tbl.to_pylist()
    assert len(rows) == 6
    assert sum(1 for r in rows if r["parse_error_code"] == "MALFORMED_RECORD_SCHEMA") == 5
    valid_row = next(r for r in rows if r["parse_error_code"] is None)
    assert valid_row["meter_serial"] == "MTR-FALLBACK"
    assert valid_row["service_point_id"] == "SP-Z1"
    assert valid_row["vendor_quality_flag"] == QualityFlag.POWER_FAIL_PARTIAL.value


@pytest.mark.unit
def test_json_array_scanner_quarantines_truncated_mismatched_delimiter_without_crashing() -> None:
    """Regression for B6/JSON delimiter stack: mismatched {[}] must fail cleanly as a quarantine row."""
    payload = (
        b'[{"meter_identifier":"SIE-OK","interval_end":"2026-11-01T00:15:00Z","delivered_kwh":1.0},'
        b'{"meter_identifier":"SIE-BAD","arr":[1,2}]'
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_json_bad",
        hes_vendor=HesVendor.SIEMENS,
        hes_endpoint_key="siemens_core",
        source_filename="bad.json",
    )
    table = pa.Table.from_batches(
        list(SiemensEnergyIpParser().parse_stream(io.BytesIO(payload), ctx).unwrap()),
        schema=RAW_PARSED_SCHEMA,
    )
    rows = table.to_pylist()
    assert len(rows) == 2
    assert rows[0]["meter_serial"] == "SIE-OK"
    assert rows[0]["parse_error_code"] is None
    assert rows[1]["parse_error_code"] == "MALFORMED_RECORD_SCHEMA"


@pytest.mark.unit
def test_siemens_parser_preserves_zero_kwh_zero_voltage_zero_export() -> None:
    payload = json.dumps(
        [
            {
                "meter_identifier": "SIE-ZERO",
                "interval_end": "2026-11-01T02:00:00Z",
                "delivered_kwh": 0.0,
                "received_kwh": 0.0,
                "voltage_avg": 0.0,
                "status": "VALID",
            }
        ]
    ).encode("utf-8")
    ctx = BatchIngestContext(
        batch_id="ig_bat_sie_zero",
        hes_vendor=HesVendor.SIEMENS,
        hes_endpoint_key="siemens_core",
        source_filename="siemens.json",
    )
    table = pa.Table.from_batches(
        list(SiemensEnergyIpParser().parse_stream(io.BytesIO(payload), ctx).unwrap()),
        schema=RAW_PARSED_SCHEMA,
    )
    rows = table.to_pylist()
    assert len(rows) == 2
    assert rows[0]["obis_code"] == "1-0:1.8.0*255"
    assert rows[0]["raw_value"] == "0.0"
    assert rows[0]["voltage_v"] == 0.0
    assert rows[1]["obis_code"] == "1-0:2.8.0*255"
    assert rows[1]["raw_value"] == "0.0"


@pytest.mark.unit
def test_siemens_parser_maps_unknown_status_to_raw_unvalidated() -> None:
    payload = json.dumps(
        [
            {
                "meter_identifier": "SIE-UNK",
                "interval_end": "2026-11-01T02:00:00Z",
                "delivered_kwh": 2.0,
                "status": "CORRUPT_VENDOR_FLAG",
            }
        ]
    ).encode("utf-8")
    ctx = BatchIngestContext(
        batch_id="ig_bat_sie_unk",
        hes_vendor=HesVendor.SIEMENS,
        hes_endpoint_key="siemens_core",
        source_filename="siemens.json",
    )
    table = pa.Table.from_batches(
        list(SiemensEnergyIpParser().parse_stream(io.BytesIO(payload), ctx).unwrap()),
        schema=RAW_PARSED_SCHEMA,
    )
    assert table.to_pylist()[0]["vendor_quality_flag"] == QualityFlag.RAW_UNVALIDATED.value


@pytest.mark.unit
def test_siemens_parser_streams_energyip_xml_payload_preserves_small_wh_fixed_point() -> None:
    xml_bytes = (
        b"<EnergyIP>\n"
        b'  <Meter meterIdentifier="SIE-XML-1" premiseId="PRM-9">\n'
        b'    <IntervalReading intervalEnd="2026-11-01T01:15:00Z" importWh="1500" exportWh="1" status="SUSPECT"/>\n'
        b"  </Meter>\n"
        b"</EnergyIP>\n"
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_sie_xml",
        hes_vendor=HesVendor.SIEMENS,
        hes_endpoint_key="siemens_core",
        source_filename="energyip.xml",
    )
    table = pa.Table.from_batches(
        list(SiemensEnergyIpParser().parse_stream(io.BytesIO(xml_bytes), ctx).unwrap()),
        schema=RAW_PARSED_SCHEMA,
    )
    rows = table.to_pylist()
    assert len(rows) == 2
    assert rows[0]["meter_serial"] == "SIE-XML-1"
    assert rows[0]["service_point_id"] == "PRM-9"
    assert rows[0]["raw_value"] == "1.5"
    assert rows[0]["vendor_quality_flag"] == QualityFlag.ESTIMATED.value
    assert rows[1]["obis_code"] == "1-0:2.8.0*255"
    assert rows[1]["raw_value"] == "0.001"


@pytest.mark.unit
def test_siemens_xml_respects_explicit_wh_unit_attribute() -> None:
    xml_bytes = (
        b"<EnergyIP>\n"
        b'  <Meter meterIdentifier="SIE-WH">\n'
        b'    <IntervalReading intervalEnd="2026-11-01T01:15:00Z" value="2500" unit="Wh"/>\n'
        b"  </Meter>\n"
        b"</EnergyIP>\n"
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_sie_wh",
        hes_vendor=HesVendor.SIEMENS,
        hes_endpoint_key="siemens_core",
        source_filename="energyip.xml",
    )
    table = pa.Table.from_batches(
        list(SiemensEnergyIpParser().parse_stream(io.BytesIO(xml_bytes), ctx).unwrap()),
        schema=RAW_PARSED_SCHEMA,
    )
    row = table.to_pylist()[0]
    assert row["raw_value"] == "2.5"
    assert row["unit"] == "kWh"


@pytest.mark.unit
def test_landis_gyr_parser_inherits_parent_serial_in_nested_multispeak_xml() -> None:
    xml_bytes = (
        b'<ms:MeterReadings xmlns:ms="http://multispeak.example/v5">\n'
        b'  <ms:MeterReading meterID="LG-NESTED" servicePointID="SP-N1">\n'
        b"    <ms:IntervalReading><ms:timeStamp>2026-11-01T00:15:00Z</ms:timeStamp><ms:value>1.25</ms:value></ms:IntervalReading>\n"
        b"    <ms:IntervalReading><ms:timeStamp>2026-11-01T00:30:00Z</ms:timeStamp><ms:value>2.50</ms:value></ms:IntervalReading>\n"
        b"  </ms:MeterReading>\n"
        b"</ms:MeterReadings>\n"
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_lg_nested",
        hes_vendor=HesVendor.LANDIS_GYR,
        hes_endpoint_key="lg_north",
        source_filename="nested.xml",
    )
    table = pa.Table.from_batches(
        list(LandisGyrParser().parse_stream(io.BytesIO(xml_bytes), ctx).unwrap()),
        schema=RAW_PARSED_SCHEMA,
    )
    rows = table.to_pylist()
    assert len(rows) == 2
    assert [r["meter_serial"] for r in rows] == ["LG-NESTED", "LG-NESTED"]
    assert [r["raw_value"] for r in rows] == ["1.25", "2.50"]

    s0 = xml_bytes[
        rows[0]["raw_byte_offset"] : rows[0]["raw_byte_offset"] + rows[0]["raw_byte_length"]
    ]
    s1 = xml_bytes[
        rows[1]["raw_byte_offset"] : rows[1]["raw_byte_offset"] + rows[1]["raw_byte_length"]
    ]
    assert b"1.25" in s0
    assert s0.endswith(b"</ms:IntervalReading>")
    assert b"2.50" in s1
    assert s1.endswith(b"</ms:IntervalReading>")


@pytest.mark.unit
def test_xml_byte_span_handles_minified_single_line_self_closing_elements() -> None:
    xml_bytes = (
        b'<Readings><Reading SerialNumber="ITR-1" ReadingTime="2026-11-01T01:00:00Z" Value="1.1"/>'
        b'<Reading SerialNumber="ITR-2" ReadingTime="2026-11-01T01:15:00Z" Value="2.2"/></Readings>'
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_itr_min",
        hes_vendor=HesVendor.ITRON,
        hes_endpoint_key="itron_east",
        source_filename="minified.xml",
    )
    table = pa.Table.from_batches(
        list(ItronOpenWayParser().parse_stream(io.BytesIO(xml_bytes), ctx).unwrap()),
        schema=RAW_PARSED_SCHEMA,
    )
    rows = table.to_pylist()
    assert len(rows) == 2
    s0 = xml_bytes[
        rows[0]["raw_byte_offset"] : rows[0]["raw_byte_offset"] + rows[0]["raw_byte_length"]
    ]
    s1 = xml_bytes[
        rows[1]["raw_byte_offset"] : rows[1]["raw_byte_offset"] + rows[1]["raw_byte_length"]
    ]
    assert s0 == b'<Reading SerialNumber="ITR-1" ReadingTime="2026-11-01T01:00:00Z" Value="1.1"/>'
    assert s1 == b'<Reading SerialNumber="ITR-2" ReadingTime="2026-11-01T01:15:00Z" Value="2.2"/>'


@pytest.mark.unit
def test_xml_parser_rejects_doctype_xxe_declaration() -> None:
    xxe = b'<?xml version="1.0"?><!DOCTYPE foo [<!ENTITY xxe SYSTEM "file:///etc/passwd">]><MeterReadings/>'
    ctx = BatchIngestContext(
        batch_id="ig_bat_xxe",
        hes_vendor=HesVendor.LANDIS_GYR,
        hes_endpoint_key="lg_north",
        source_filename="xxe.xml",
    )
    res = LandisGyrParser().parse_stream(io.BytesIO(xxe), ctx)
    assert res.is_err
    assert res.unwrap_err().code == "MALFORMED_XML_PAYLOAD"


@pytest.mark.unit
def test_xml_parser_blocks_doctype_smuggled_past_8kib_comment() -> None:
    """Regression for BLOCKER B7: DTD placed after >8 KiB XML comment MUST be blocked."""
    padding_comment = b"<!-- " + (b"X" * 10_000) + b" -->\n"
    smuggled = (
        b'<?xml version="1.0"?>\n'
        + padding_comment
        + b'<!DOCTYPE foo [<!ENTITY xxe SYSTEM "file:///etc/passwd">]>\n'
        + b'<MeterReadings><IntervalReading meterID="LG-1" timeStamp="2026-11-01T00:00:00Z" value="1.0"/></MeterReadings>'
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_xxe_b7",
        hes_vendor=HesVendor.LANDIS_GYR,
        hes_endpoint_key="lg_north",
        source_filename="smuggled.xml",
    )
    stream_res = LandisGyrParser().parse_stream(io.BytesIO(smuggled), ctx)
    if stream_res.is_ok:
        batches = list(stream_res.unwrap())
        table = pa.Table.from_batches(batches, schema=RAW_PARSED_SCHEMA)
        rows = table.to_pylist()
        assert len(rows) == 1
        assert rows[0]["parse_error_code"] == "MALFORMED_XML_PAYLOAD"
    else:
        assert stream_res.unwrap_err().code == "MALFORMED_XML_PAYLOAD"


@pytest.mark.unit
def test_csv_parser_handles_utf8_bom_uppercase_headers_multiline_quotes() -> None:
    csv_bytes = (
        b"\xef\xbb\xbf\n\nMETER_SERIAL,MEASURED_AT_UTC,VALUE,UNIT,SERVICE_POINT_ID\n"
        b'MTR-BOM,2026-11-01T00:15:00Z,0.0,kWh,"SP line1\nline2"\n'
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_csv_bom",
        hes_vendor=GENERIC_VENDOR_KEY,
        hes_endpoint_key="sandbox",
        source_filename="bom.csv",
    )
    table = pa.Table.from_batches(
        list(CanonicalGenericParser().parse_stream(io.BytesIO(csv_bytes), ctx).unwrap()),
        schema=RAW_PARSED_SCHEMA,
    )
    assert table.num_rows == 1
    row = table.to_pylist()[0]
    assert row["meter_serial"] == "MTR-BOM"
    assert row["raw_value"] == "0.0"
    assert row["service_point_id"] == "SP line1\nline2"


@pytest.mark.unit
def test_csv_parser_recovers_from_unclosed_quote_dos_without_losing_subsequent_rows() -> None:
    csv_bytes = (
        b"meter_serial,measured_at_utc,value,unit,service_point_id\n"
        b'MTR-BAD,2026-11-01T00:15:00Z,1.0,kWh,"unclosed quote\n'
        + (b"MTR-OK,2026-11-01T00:30:00Z,2.0,kWh,SP-1\n" * 60)
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_csv_dos",
        hes_vendor=GENERIC_VENDOR_KEY,
        hes_endpoint_key="sandbox",
        source_filename="dos.csv",
    )
    table = pa.Table.from_batches(
        list(CanonicalGenericParser().parse_stream(io.BytesIO(csv_bytes), ctx).unwrap()),
        schema=RAW_PARSED_SCHEMA,
    )
    rows = table.to_pylist()
    assert rows[0]["parse_error_code"] == "MALFORMED_RECORD_SCHEMA"
    valid_rows = [r for r in rows if r["parse_error_code"] is None]
    assert len(valid_rows) == 60
    assert valid_rows[0]["meter_serial"] == "MTR-OK"


@pytest.mark.unit
def test_ndjson_quarantines_malformed_first_line_while_keeping_subsequent_rows() -> None:
    ndjson = (
        b"{malformed-line-one\n"
        b'{"meter_serial":"MTR-OK","timestamp":"2026-11-01T00:15:00Z","value":0.0,"voltage_v":0.0}\n'
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_ndjson_l1",
        hes_vendor=GENERIC_VENDOR_KEY,
        hes_endpoint_key="sandbox",
        source_filename="ndjson.jsonl",
    )
    table = pa.Table.from_batches(
        list(CanonicalGenericParser().parse_stream(io.BytesIO(ndjson), ctx).unwrap()),
        schema=RAW_PARSED_SCHEMA,
    )
    rows = table.to_pylist()
    assert len(rows) == 2
    assert rows[0]["parse_error_code"] == "MALFORMED_RECORD_SCHEMA"
    assert rows[1]["meter_serial"] == "MTR-OK"
    assert rows[1]["raw_value"] == "0.0"
    assert rows[1]["voltage_v"] == 0.0


@pytest.mark.unit
def test_canonical_generic_parser_streams_parquet_fills_null_defaults() -> None:
    src_table = pa.table(
        {
            "meter_serial": ["MTR-P1", "MTR-P2"],
            "measured_at_utc": ["2026-11-01T00:15:00Z", "2026-11-01T00:30:00Z"],
            "value": ["1.25", "0.0"],
            "unit": ["kWh", "kWh"],
            "profile_type": [None, "DAILY_BILLING"],
            "revision": pa.array([None, 2], type=pa.int32()),
            "status_word": pa.array([None, 8], type=pa.int64()),
            "quality_flag": [None, "BOGUS_FLAG"],
        }
    )
    ctx = BatchIngestContext(
        batch_id="ig_bat_pq_stream",
        hes_vendor=GENERIC_VENDOR_KEY,
        hes_endpoint_key="sandbox",
        source_filename="demo.parquet",
    )
    batches = list(
        CanonicalGenericParser()
        .parse_stream(io.BytesIO(table_to_parquet_bytes(src_table)), ctx, chunk_size=1)
        .unwrap()
    )
    assert len(batches) == 2
    combined = pa.Table.from_batches(batches, schema=RAW_PARSED_SCHEMA)
    rows = combined.to_pylist()
    assert [r["row_index"] for r in rows] == [0, 1]
    assert rows[0]["profile_type"] == ProfileType.INTERVAL_LOAD.value
    assert rows[0]["revision"] == 0
    assert rows[0]["status_word"] == 0
    assert rows[0]["vendor_quality_flag"] == QualityFlag.VALIDATED.value
    assert rows[1]["profile_type"] == ProfileType.DAILY_BILLING.value
    assert rows[1]["vendor_quality_flag"] == QualityFlag.RAW_UNVALIDATED.value


@pytest.mark.unit
def test_canonical_generic_parser_blocks_parquet_bomb() -> None:
    big = pa.table({"meter_serial": [f"MTR-{i:04d}-" + ("A" * 512) for i in range(100)]})
    ctx = BatchIngestContext(
        batch_id="ig_bat_pq_bomb",
        hes_vendor=GENERIC_VENDOR_KEY,
        hes_endpoint_key="sandbox",
        source_filename="bomb.parquet",
    )
    parser = CanonicalGenericParser(max_uncompressed_parquet_bytes=4096)
    res = parser.parse_stream(io.BytesIO(table_to_parquet_bytes(big)), ctx)
    assert res.is_err
    assert res.unwrap_err().code == "PARQUET_BOMB_DETECTED"


@pytest.mark.unit
def test_landis_gyr_parser_parses_dual_channel_json_rows() -> None:
    ctx = BatchIngestContext(
        batch_id="ig_bat_lg_json",
        hes_vendor=HesVendor.LANDIS_GYR,
        hes_endpoint_key="lg_north",
        source_filename="lg.json",
    )
    lg_json = json.dumps(
        [
            {
                "meter_serial": "LG-1",
                "timestamp": "2026-11-01T00:15:00Z",
                "kwh_delivered": 1.5,
                "kwh_received": 0.25,
            },
            "bad-item",
        ]
    ).encode("utf-8")
    rows = pa.Table.from_batches(
        list(LandisGyrParser().parse_stream(io.BytesIO(lg_json), ctx).unwrap()),
        schema=RAW_PARSED_SCHEMA,
    ).to_pylist()
    assert len(rows) == 3
    assert rows[0]["obis_code"] == "1-0:1.8.0*255"
    assert rows[0]["raw_value"] == "1.5"
    assert rows[1]["obis_code"] == "1-0:2.8.0*255"
    assert rows[1]["raw_value"] == "0.25"
    assert rows[2]["parse_error_code"] == "MALFORMED_RECORD_SCHEMA"


@pytest.mark.unit
def test_landis_gyr_parser_parses_csv_rows() -> None:
    ctx = BatchIngestContext(
        batch_id="ig_bat_lg_csv",
        hes_vendor=HesVendor.LANDIS_GYR,
        hes_endpoint_key="lg_north",
        source_filename="lg.csv",
    )
    lg_csv = b"meter_serial,timestamp,kwh_delivered\nLG-2,2026-11-01T00:30:00Z,2.0\n"
    rows = pa.Table.from_batches(
        list(LandisGyrParser().parse_stream(io.BytesIO(lg_csv), ctx).unwrap()),
        schema=RAW_PARSED_SCHEMA,
    ).to_pylist()
    assert len(rows) == 1
    assert rows[0]["meter_serial"] == "LG-2"
    assert rows[0]["raw_value"] == "2.0"


@pytest.mark.unit
def test_itron_parser_parses_json_envelope() -> None:
    ctx = BatchIngestContext(
        batch_id="ig_bat_itr_json",
        hes_vendor=HesVendor.ITRON,
        hes_endpoint_key="itron_east",
        source_filename="itr.json",
    )
    itr_json = json.dumps(
        {
            "readings": [
                {
                    "serial_number": "ITR-1",
                    "last_reading_time": "2026-11-01T01:00:00Z",
                    "kwh_delivered": 2.5,
                }
            ]
        }
    ).encode("utf-8")
    rows = pa.Table.from_batches(
        list(ItronOpenWayParser().parse_stream(io.BytesIO(itr_json), ctx).unwrap()),
        schema=RAW_PARSED_SCHEMA,
    ).to_pylist()
    assert len(rows) == 1
    assert rows[0]["meter_serial"] == "ITR-1"
    assert rows[0]["raw_value"] == "2.5"


@pytest.mark.unit
def test_itron_parser_parses_csv_rows() -> None:
    ctx = BatchIngestContext(
        batch_id="ig_bat_itr_csv",
        hes_vendor=HesVendor.ITRON,
        hes_endpoint_key="itron_east",
        source_filename="itr.csv",
    )
    itr_csv = b"serial_number,last_reading_time,kwh_delivered\nITR-2,2026-11-01T01:15:00Z,3.5\n"
    rows = pa.Table.from_batches(
        list(ItronOpenWayParser().parse_stream(io.BytesIO(itr_csv), ctx).unwrap()),
        schema=RAW_PARSED_SCHEMA,
    ).to_pylist()
    assert len(rows) == 1
    assert rows[0]["meter_serial"] == "ITR-2"
    assert rows[0]["raw_value"] == "3.5"


@pytest.mark.unit
def test_siemens_parser_parses_csv_dual_channel_wh() -> None:
    ctx = BatchIngestContext(
        batch_id="ig_bat_sie_csv",
        hes_vendor=HesVendor.SIEMENS,
        hes_endpoint_key="siemens_core",
        source_filename="sie.csv",
    )
    sie_csv = b"meter_identifier,interval_end,import_wh,export_wh,status\nSIE-1,2026-11-01T02:00:00Z,2500,500,MISSING\n"
    rows = pa.Table.from_batches(
        list(SiemensEnergyIpParser().parse_stream(io.BytesIO(sie_csv), ctx).unwrap()),
        schema=RAW_PARSED_SCHEMA,
    ).to_pylist()
    assert len(rows) == 2
    assert rows[0]["raw_value"] == "2.5"
    assert rows[1]["raw_value"] == "0.5"
    assert rows[0]["vendor_quality_flag"] == QualityFlag.POWER_FAIL_PARTIAL.value


@pytest.mark.unit
def test_parsers_reject_non_positive_chunk_size_or_non_seekable_stream() -> None:
    ctx = BatchIngestContext(
        batch_id="ig_bat_bad_args",
        hes_vendor=HesVendor.ZONOS,
        hes_endpoint_key="zonos_main",
        source_filename="z.json",
    )
    bad_chunk = ZonosProfileParser().parse_stream(io.BytesIO(b"[]"), ctx, chunk_size=0)
    assert bad_chunk.is_err
    assert bad_chunk.unwrap_err().code == "INVALID_CHUNK_SIZE"

    non_seek = ZonosProfileParser().parse_stream(_NonSeekableBytes(b"[]"), ctx)
    assert non_seek.is_err
    assert non_seek.unwrap_err().code == "NON_SEEKABLE_STREAM"
