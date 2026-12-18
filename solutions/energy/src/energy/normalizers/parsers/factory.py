"""Factory assembling built-in HES vendor parsers into an Open-Closed VendorParserRegistry."""

from __future__ import annotations

from energy.logic.vee.registry import VendorParserRegistry
from energy.normalizers.parsers.canonical_generic import CanonicalGenericParser
from energy.normalizers.parsers.itron import ItronOpenWayParser
from energy.normalizers.parsers.landis_gyr import LandisGyrParser
from energy.normalizers.parsers.siemens import SiemensEnergyIpParser
from energy.normalizers.parsers.zonos import ZonosProfileParser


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
