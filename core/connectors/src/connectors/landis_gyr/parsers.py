"""XXE-safe streaming XML/JSON/NDJSON/CSV wire parser for Landis+Gyr exports."""

from __future__ import annotations

from connectors.contracts import WirePayloadParserPort
from connectors.runtime.xml_parser import GenericMultiFormatWireParser
from seedwork import DomainError, Result

_LG_XML_RECORD_TAGS: frozenset[str] = frozenset({"interval", "reading", "intervalblock"})
_LG_XML_ANCESTOR_KEYS: frozenset[str] = frozenset(
    {
        "meterserial",
        "meter_serial",
        "deviceid",
        "serial_number",
        "servicepointid",
        "service_point_id",
        "obis",
    }
)


def build_parser() -> Result[WirePayloadParserPort, DomainError]:
    """Factory referenced by ``connectors.landis_gyr.manifest``."""
    return Result.ok(
        GenericMultiFormatWireParser(
            vendor="landis_gyr",
            xml_record_tags=_LG_XML_RECORD_TAGS,
            xml_ancestor_keys=_LG_XML_ANCESTOR_KEYS,
        )
    )


__all__ = ["build_parser"]
