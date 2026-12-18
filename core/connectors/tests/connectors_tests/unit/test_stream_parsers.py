"""Zero-mock unit tests for XXE-safe multi-format streaming wire parsers."""

from __future__ import annotations

import io

import pytest

from connectors.itron.parsers import build_parser as build_itron_parser
from connectors.landis_gyr.parsers import build_parser as build_lg_parser
from connectors.runtime.xml_parser import normalize_record_aliases
from connectors.siemens.parsers import build_parser as build_siemens_parser
from connectors.zonos.parsers import build_parser as build_zonos_parser
from seedwork import JsonDict


@pytest.mark.unit
def test_itron_parser_streams_xml_with_inherited_ancestor_context() -> None:
    xml_bytes = (
        b"<Export>"
        b"<Meter><MeterNumber>MTR-100</MeterNumber>"
        b"<Reading><Value>12.5</Value><Timestamp>2026-06-15T00:00:00Z</Timestamp></Reading>"
        b"</Meter>"
        b"</Export>"
    )
    parser = build_itron_parser().unwrap()
    res = parser.parse_stream(io.BytesIO(xml_bytes))
    assert res.is_ok
    rows = list(res.unwrap())
    assert len(rows) == 1
    assert rows[0].fields["meternumber"] == "MTR-100"
    assert rows[0].fields["value"] == "12.5"


@pytest.mark.unit
def test_xml_parser_rejects_xxe_doctype_declaration() -> None:
    xxe_xml = (
        b'<?xml version="1.0"?>'
        b'<!DOCTYPE foo [<!ENTITY xxe SYSTEM "file:///etc/passwd">]>'
        b"<Export><Reading><Value>&xxe;</Value></Reading></Export>"
    )
    parser = build_itron_parser().unwrap()
    res = parser.parse_stream(io.BytesIO(xxe_xml))
    assert res.is_err
    assert res.unwrap_err().code == "XML_FORBIDDEN_DOCTYPE"


@pytest.mark.unit
def test_landis_gyr_parser_streams_ndjson_records() -> None:
    ndjson = b'{"meter_serial":"LG-1","value":1.5}\n{"meter_serial":"LG-2","value":2.5}\n'
    parser = build_lg_parser().unwrap()
    res = parser.parse_stream(io.BytesIO(ndjson))
    assert res.is_ok
    rows = list(res.unwrap())
    assert [r.fields["meter_serial"] for r in rows] == ["LG-1", "LG-2"]


@pytest.mark.unit
def test_siemens_parser_streams_json_envelope_records() -> None:
    payload = b'{"readings":[{"device_id":"SIE-1","value":9.25}]}'
    parser = build_siemens_parser().unwrap()
    res = parser.parse_stream(io.BytesIO(payload))
    assert res.is_ok
    rows = list(res.unwrap())
    assert len(rows) == 1
    assert rows[0].fields["device_id"] == "SIE-1"


@pytest.mark.unit
def test_zonos_parser_streams_csv_records() -> None:
    csv_bytes = b"serial_number,value,quality\nZON-1,4.2,VALID\nZON-2,5.1,ESTIMATED\n"
    parser = build_zonos_parser().unwrap()
    res = parser.parse_stream(io.BytesIO(csv_bytes))
    assert res.is_ok
    rows = list(res.unwrap())
    assert len(rows) == 2
    assert rows[0].fields == {"serial_number": "ZON-1", "value": "4.2", "quality": "VALID"}


@pytest.mark.unit
def test_stream_parser_rejects_unsupported_format_hint() -> None:
    parser = build_zonos_parser().unwrap()
    res = parser.parse_stream(io.BytesIO(b"{}"), format_hint="parquet")
    assert res.is_err
    assert res.unwrap_err().code == "UNSUPPORTED_PAYLOAD_FORMAT"


@pytest.mark.unit
def test_xml_parser_rejects_malformed_xml_syntax() -> None:
    parser = build_itron_parser().unwrap()
    res = parser.parse_stream(io.BytesIO(b"<Export><Unclosed>"))
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_XML_PAYLOAD"


@pytest.mark.unit
def test_stream_parser_returns_empty_iterator_for_blank_streams() -> None:
    parser = build_lg_parser().unwrap()
    assert list(parser.parse_stream(io.BytesIO(b""), format_hint="json").unwrap()) == []
    assert list(parser.parse_stream(io.BytesIO(b""), format_hint="csv").unwrap()) == []


@pytest.mark.unit
def test_stream_parser_rejects_malformed_json_payload() -> None:
    parser = build_siemens_parser().unwrap()
    res = parser.parse_stream(io.BytesIO(b'{"broken":'), format_hint="json")
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_JSON_PAYLOAD"


@pytest.mark.unit
def test_stream_parser_rejects_malformed_ndjson_line() -> None:
    parser = build_lg_parser().unwrap()
    res = parser.parse_stream(io.BytesIO(b'{"ok":1}\nnot-json\n'), format_hint="ndjson")
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_NDJSON_RECORD"


@pytest.mark.unit
def test_xml_parser_extracts_namespaced_attributes() -> None:
    xml_bytes = (
        b'<Export xmlns="urn:test">'
        b'<Meter meterNumber="MTR-NS">'
        b'<Reading status="GOOD"><Value unit="kWh">18.4</Value></Reading>'
        b"</Meter>"
        b"</Export>"
    )
    parser = build_itron_parser().unwrap()
    rows = list(parser.parse_stream(io.BytesIO(xml_bytes)).unwrap())
    assert len(rows) == 1
    assert rows[0].fields["meternumber"] == "MTR-NS"
    assert rows[0].fields["status"] == "GOOD"
    assert rows[0].fields["value_unit"] == "kWh"


@pytest.mark.unit
def test_normalize_record_aliases_maps_vendor_keys_without_mutating_source() -> None:
    raw: JsonDict = {"MeterNumber": "M-1", "kWh": 4.5}
    normalized = normalize_record_aliases(
        raw, alias_map={"device_serial": ("meternumber", "serial")}
    )
    assert normalized["device_serial"] == "M-1"
    assert normalized["MeterNumber"] == "M-1"


@pytest.mark.unit
def test_xml_parser_rejects_utf16le_xxe_doctype_declaration() -> None:
    xml_text = (
        '<?xml version="1.0" encoding="UTF-16"?>'
        '<!DOCTYPE foo [<!ENTITY xxe SYSTEM "file:///etc/passwd">]>'
        "<Export><Reading><Value>&xxe;</Value></Reading></Export>"
    )
    utf16_bytes = xml_text.encode("utf-16")
    parser = build_itron_parser().unwrap()
    res = parser.parse_stream(io.BytesIO(utf16_bytes))
    assert res.is_err
    assert res.unwrap_err().code == "XML_FORBIDDEN_DOCTYPE"


@pytest.mark.unit
def test_xml_parser_rejects_excessive_nesting_depth() -> None:
    depth = 150
    deep_xml = ("<a>" * depth + "<Reading><Value>1</Value></Reading>" + "</a>" * depth).encode(
        "utf-8"
    )
    parser = build_itron_parser().unwrap()
    res = parser.parse_stream(io.BytesIO(deep_xml), format_hint="xml")
    assert res.is_err
    assert res.unwrap_err().code == "XML_DEPTH_EXCEEDED"


@pytest.mark.unit
def test_json_parser_rejects_excessive_nesting_depth() -> None:
    depth = 80
    deep_json = ('{"a":' * depth + "1" + "}" * depth).encode("utf-8")
    parser = build_siemens_parser().unwrap()
    res = parser.parse_stream(io.BytesIO(deep_json), format_hint="json")
    assert res.is_err
    assert res.unwrap_err().code == "JSON_DEPTH_EXCEEDED"


@pytest.mark.unit
def test_stream_parser_rejects_invalid_utf8_payload() -> None:
    parser = build_zonos_parser().unwrap()
    res = parser.parse_stream(io.BytesIO(b"\xff\xfe\xfd"), format_hint="csv")
    assert res.is_err
    assert res.unwrap_err().code == "INVALID_UTF8_PAYLOAD"


@pytest.mark.unit
@pytest.mark.parametrize("fmt", ["json", "ndjson"])
def test_stream_parser_handles_extreme_json_nesting_without_recursion_error(fmt: str) -> None:
    depth = 10_000
    deep_payload = ('{"a":' * depth + "1" + "}" * depth + "\n").encode("utf-8")
    parser = build_siemens_parser().unwrap()
    res = parser.parse_stream(io.BytesIO(deep_payload), format_hint=fmt)
    assert res.is_err
    assert res.unwrap_err().code == "JSON_DEPTH_EXCEEDED"
