"""XXE-safe streaming XML/JSON/NDJSON/CSV wire parser for Itron OpenWay exports."""

from __future__ import annotations

from connectors.contracts import WirePayloadParserPort
from connectors.runtime.xml_parser import GenericMultiFormatWireParser
from seedwork import DomainError, Result

_ITRON_XML_RECORD_TAGS: frozenset[str] = frozenset({"reading", "interval", "meterreading"})
_ITRON_XML_ANCESTOR_KEYS: frozenset[str] = frozenset(
    {
        "meternumber",
        "endpointid",
        "serialnumber",
        "serial_number",
        "meter_serial",
        "servicepointid",
        "service_point_id",
    }
)


def build_parser() -> Result[WirePayloadParserPort, DomainError]:
    """Factory referenced by ``connectors.itron.manifest``."""
    return Result.ok(
        GenericMultiFormatWireParser(
            vendor="itron",
            xml_record_tags=_ITRON_XML_RECORD_TAGS,
            xml_ancestor_keys=_ITRON_XML_ANCESTOR_KEYS,
        )
    )


__all__ = ["build_parser"]
