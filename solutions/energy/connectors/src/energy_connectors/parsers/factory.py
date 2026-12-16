"""Factory assembling built-in HES vendor parsers into an Open-Closed VendorParserRegistry."""

from __future__ import annotations

from energy_ami.registry import VendorParserRegistry
from energy_connectors.parsers.canonical_generic import CanonicalGenericParser
from energy_connectors.parsers.itron import ItronOpenWayParser
from energy_connectors.parsers.landis_gyr import LandisGyrParser
from energy_connectors.parsers.siemens import SiemensEnergyIpParser
from energy_connectors.parsers.zonos import ZonosProfileParser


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
