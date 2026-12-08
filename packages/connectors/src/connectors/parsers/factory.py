"""Factory assembling built-in HES vendor parsers into an Open-Closed VendorParserRegistry."""

from __future__ import annotations

from ami.registry import VendorParserRegistry
from connectors.parsers.canonical_generic import CanonicalGenericParser
from connectors.parsers.itron import ItronOpenWayParser
from connectors.parsers.landis_gyr import LandisGyrParser
from connectors.parsers.siemens import SiemensEnergyIpParser
from connectors.parsers.zonos import ZonosProfileParser


def default_vendor_parser_registry() -> VendorParserRegistry:
    """Create a VendorParserRegistry populated with all built-in HES vendor parser connectors."""
    return VendorParserRegistry(
        (
            ZonosProfileParser(),
            LandisGyrParser(),
            ItronOpenWayParser(),
            SiemensEnergyIpParser(),
            CanonicalGenericParser(),
        )
    )
