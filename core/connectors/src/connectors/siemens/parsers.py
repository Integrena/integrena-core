"""XXE-safe streaming XML/JSON/NDJSON/CSV wire parser for Siemens EnergyIP exports."""

from __future__ import annotations

from connectors.contracts import WirePayloadParserPort
from connectors.runtime.xml_parser import GenericMultiFormatWireParser
from seedwork import DomainError, Result

_SIEMENS_XML_RECORD_TAGS: frozenset[str] = frozenset({"reading", "interval", "channelreading"})
_SIEMENS_XML_ANCESTOR_KEYS: frozenset[str] = frozenset(
    {
        "deviceid",
        "meter_serial",
        "serial_number",
        "usagepointid",
        "service_point_id",
        "obis",
    }
)


def build_parser() -> Result[WirePayloadParserPort, DomainError]:
    """Factory referenced by ``connectors.siemens.manifest``."""
    return Result.ok(
        GenericMultiFormatWireParser(
            vendor="siemens",
            xml_record_tags=_SIEMENS_XML_RECORD_TAGS,
            xml_ancestor_keys=_SIEMENS_XML_ANCESTOR_KEYS,
        )
    )


__all__ = ["build_parser"]
