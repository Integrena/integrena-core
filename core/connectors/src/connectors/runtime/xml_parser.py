"""XXE/DTD-hardened streaming XML parser for vendor exports (requires ``connectors[parsers]``)."""

from __future__ import annotations

import re
from collections.abc import Iterator
from typing import BinaryIO

from lxml import etree

from connectors.contracts import WireParsedRecord
from connectors.runtime.stream_parser import (
    coerce_json_dict,
    iter_csv_records,
    iter_json_records,
    iter_ndjson_records,
    sniff_stream_format,
)
from seedwork import DomainError, JsonDict, Result, ValidationError

_FORBIDDEN_XML_DECL_RE = re.compile(rb"<!(?:DOCTYPE|ENTITY)\b", re.IGNORECASE)
_MAX_XML_BYTES = 32 * 1024 * 1024
_MAX_XML_DEPTH = 128


def _local_tag(tag: object) -> str:
    if not isinstance(tag, str):
        return ""
    if "}" in tag:
        return tag.rsplit("}", 1)[-1].lower()
    return tag.lower()


def _attr_str(val: object) -> str:
    if isinstance(val, bytes):
        return val.decode("utf-8", errors="replace").strip()
    return str(val).strip()


def iter_xml_records(
    stream: BinaryIO,
    *,
    record_tags: frozenset[str],
    ancestor_context_keys: frozenset[str],
) -> Result[Iterator[WireParsedRecord], DomainError]:
    """Parse XML safely with encoding-agnostic DTD/XXE rejection and bounded iterative walk."""
    start_pos = stream.tell()
    raw_bytes = stream.read(_MAX_XML_BYTES + 1)
    if len(raw_bytes) > _MAX_XML_BYTES:
        return Result.fail(
            ValidationError(
                code="XML_PAYLOAD_TOO_LARGE",
                message=f"XML stream exceeds {_MAX_XML_BYTES} byte safety ceiling.",
                remediation_hint="Split oversized XML documents into bounded chunks.",
            )
        )
    if _FORBIDDEN_XML_DECL_RE.search(raw_bytes):
        return Result.fail(
            ValidationError(
                code="XML_FORBIDDEN_DOCTYPE",
                message="XML payload contains forbidden DOCTYPE or ENTITY declaration (XXE blocked).",
                remediation_hint="Strip DOCTYPE/ENTITY declarations from vendor XML exports.",
            )
        )
    if not raw_bytes.strip():
        return Result.ok(iter(()))

    parser = etree.XMLParser(
        resolve_entities=False,
        no_network=True,
        dtd_validation=False,
        load_dtd=False,
        huge_tree=False,
    )
    try:
        root = etree.fromstring(raw_bytes, parser=parser)
    except etree.XMLSyntaxError as exc:
        return Result.fail(
            ValidationError(
                code="INVALID_XML_PAYLOAD",
                message=f"XML syntax error: {exc}",
                remediation_hint="Verify the vendor XML export is well-formed.",
            )
        )

    # Encoding-agnostic DTD/XXE check (catches UTF-16LE/UTF-16BE DOCTYPE declarations).
    docinfo = root.getroottree().docinfo
    if (
        docinfo.internalDTD is not None
        or docinfo.externalDTD is not None
        or docinfo.public_id is not None
        or docinfo.system_url is not None
    ):
        return Result.fail(
            ValidationError(
                code="XML_FORBIDDEN_DOCTYPE",
                message="XML document declares a forbidden DOCTYPE or DTD (XXE blocked).",
                remediation_hint="Strip DOCTYPE/DTD declarations from vendor XML exports.",
            )
        )

    records: list[WireParsedRecord] = []
    stack: list[tuple[etree._Element, dict[str, str], int]] = [(root, {}, 1)]

    while stack:
        elem, inherited, depth = stack.pop()
        if depth > _MAX_XML_DEPTH:
            return Result.fail(
                ValidationError(
                    code="XML_DEPTH_EXCEEDED",
                    message=f"XML nesting depth exceeds safety ceiling ({_MAX_XML_DEPTH}).",
                    remediation_hint="Reject or flatten excessively nested XML payloads.",
                )
            )
        local = _local_tag(elem.tag)
        current_ctx = dict(inherited)
        for attr_k, attr_v in elem.attrib.items():
            k_low = _local_tag(attr_k)
            val_str = _attr_str(attr_v)
            if k_low in ancestor_context_keys and val_str:
                current_ctx[k_low] = val_str
        children = list(elem)
        for child in children:
            c_low = _local_tag(child.tag)
            if c_low in ancestor_context_keys and child.text and child.text.strip():
                current_ctx[c_low] = child.text.strip()

        if local in record_tags:
            row: dict[str, object] = dict(current_ctx)
            for attr_k, attr_v in elem.attrib.items():
                row[_local_tag(attr_k)] = _attr_str(attr_v)
            for child in children:
                c_low = _local_tag(child.tag)
                if child.text and child.text.strip():
                    row[c_low] = child.text.strip()
                for c_attr_k, c_attr_v in child.attrib.items():
                    row[f"{c_low}_{_local_tag(c_attr_k)}"] = _attr_str(c_attr_v)
            if elem.text and elem.text.strip():
                row["value_text"] = elem.text.strip()
            fields_res = coerce_json_dict(row)
            if fields_res.is_err:
                return Result.fail(fields_res.unwrap_err())
            records.append(
                WireParsedRecord(
                    record_index=len(records),
                    fields=fields_res.unwrap(),
                    byte_offset=start_pos,
                    byte_length=len(raw_bytes),
                )
            )
            continue

        # Push children in reverse order to preserve left-to-right document order.
        for child in reversed(children):
            stack.append((child, current_ctx, depth + 1))

    return Result.ok(iter(records))


class GenericMultiFormatWireParser:
    """Reusable multi-format (XML/JSON/NDJSON/CSV) wire parser parameterized per vendor."""

    def __init__(
        self,
        *,
        vendor: str,
        xml_record_tags: frozenset[str],
        xml_ancestor_keys: frozenset[str],
        json_container_keys: tuple[str, ...] = (
            "records",
            "readings",
            "intervals",
            "data",
            "items",
        ),
    ) -> None:
        self._vendor = vendor
        self._xml_record_tags = xml_record_tags
        self._xml_ancestor_keys = xml_ancestor_keys
        self._json_container_keys = json_container_keys

    @property
    def vendor(self) -> str:
        return self._vendor

    def parse_stream(
        self,
        stream: BinaryIO,
        *,
        format_hint: str | None = None,
    ) -> Result[Iterator[WireParsedRecord], DomainError]:
        fmt_res = sniff_stream_format(stream, format_hint=format_hint)
        if fmt_res.is_err:
            return Result.fail(fmt_res.unwrap_err())
        fmt = fmt_res.unwrap()
        if fmt == "xml":
            return iter_xml_records(
                stream,
                record_tags=self._xml_record_tags,
                ancestor_context_keys=self._xml_ancestor_keys,
            )
        if fmt == "csv":
            return iter_csv_records(stream)
        if fmt == "ndjson":
            return iter_ndjson_records(stream)
        return iter_json_records(
            stream,
            record_container_keys=self._json_container_keys,
        )


def normalize_record_aliases(
    fields: JsonDict, *, alias_map: dict[str, tuple[str, ...]]
) -> JsonDict:
    """Project vendor-specific field aliases onto consistent raw wire keys without dropping source fields."""
    enriched: JsonDict = dict(fields)
    lowered = {k.lower(): v for k, v in fields.items()}
    for canonical_wire_key, candidates in alias_map.items():
        if canonical_wire_key in enriched and enriched[canonical_wire_key] not in (None, ""):
            continue
        for cand in candidates:
            val = lowered.get(cand.lower())
            if val is not None and val != "":
                enriched[canonical_wire_key] = val
                break
    return enriched


__all__ = [
    "GenericMultiFormatWireParser",
    "iter_xml_records",
    "normalize_record_aliases",
]
