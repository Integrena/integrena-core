"""API-safe ConnectorManifestRegistry indexing all 16 built-in common connectors."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from collections.abc import Set as AbstractSet
from types import MappingProxyType

from connections.manifests import ConnectorCatalogItemDto, ManifestDiscoveryCatalog
from connectors.contracts import ConnectorManifest
from connectors.esri.manifest import MANIFEST as ESRI_MANIFEST
from connectors.generic_rest.manifest import MANIFEST as GENERIC_REST_MANIFEST
from connectors.ibm_maximo.manifest import MANIFEST as IBM_MAXIMO_MANIFEST
from connectors.itron.manifest import MANIFEST as ITRON_MANIFEST
from connectors.itron_ee.manifest import MANIFEST as ITRON_EE_MANIFEST
from connectors.kafka.manifest import MANIFEST as KAFKA_MANIFEST
from connectors.landis_gyr.manifest import MANIFEST as LANDIS_GYR_MANIFEST
from connectors.oms.manifest import MANIFEST as OMS_MANIFEST
from connectors.oracle_ccb.manifest import MANIFEST as ORACLE_CCB_MANIFEST
from connectors.oracle_mdm.manifest import MANIFEST as ORACLE_MDM_MANIFEST
from connectors.sap_isu.manifest import MANIFEST as SAP_ISU_MANIFEST
from connectors.sensus.manifest import MANIFEST as SENSUS_MANIFEST
from connectors.sftp.manifest import MANIFEST as SFTP_MANIFEST
from connectors.siemens.manifest import MANIFEST as SIEMENS_MANIFEST
from connectors.webhook.manifest import MANIFEST as WEBHOOK_MANIFEST
from connectors.zonos.manifest import MANIFEST as ZONOS_MANIFEST

BUILTIN_CONNECTOR_MANIFESTS: tuple[ConnectorManifest, ...] = (
    GENERIC_REST_MANIFEST,
    KAFKA_MANIFEST,
    SFTP_MANIFEST,
    WEBHOOK_MANIFEST,
    SAP_ISU_MANIFEST,
    ORACLE_CCB_MANIFEST,
    IBM_MAXIMO_MANIFEST,
    ESRI_MANIFEST,
    ORACLE_MDM_MANIFEST,
    ITRON_EE_MANIFEST,
    ITRON_MANIFEST,
    LANDIS_GYR_MANIFEST,
    SIEMENS_MANIFEST,
    SENSUS_MANIFEST,
    ZONOS_MANIFEST,
    OMS_MANIFEST,
)


class ConnectorManifestRegistry:
    """Immutable, fail-closed manifest registry supporting primary vendors and aliases."""

    def __init__(self, manifests: Sequence[ConnectorManifest]) -> None:
        ordered: list[ConnectorManifest] = []
        by_key: dict[str, ConnectorManifest] = {}
        owners: dict[str, str] = {}
        for manifest in manifests:
            item = manifest.catalog_item
            primary = item.vendor.strip().lower()
            if not primary:
                raise ValueError("ConnectorManifest vendor key must be non-empty.")
            keys = (primary, *(alias.strip().lower() for alias in item.vendor_aliases))
            seen_in_manifest: set[str] = set()
            for key in keys:
                if not key:
                    raise ValueError(f"Connector '{primary}' declared an empty vendor alias.")
                if key in seen_in_manifest:
                    raise ValueError(
                        f"Connector '{primary}' declared duplicate vendor alias '{key}'."
                    )
                if key in owners:
                    raise ValueError(
                        f"Conflicting connector key '{key}' claimed by both "
                        f"'{owners[key]}' and '{primary}'."
                    )
                seen_in_manifest.add(key)
                owners[key] = primary
                by_key[key] = manifest
            ordered.append(manifest)
        self._manifests: tuple[ConnectorManifest, ...] = tuple(ordered)
        self._by_key: Mapping[str, ConnectorManifest] = MappingProxyType(by_key)

    def list_manifests(self) -> tuple[ConnectorManifest, ...]:
        return self._manifests

    def get_manifest(self, vendor: str) -> ConnectorManifest | None:
        return self._by_key.get(vendor.strip().lower())

    def catalog_items(self) -> tuple[ConnectorCatalogItemDto, ...]:
        return tuple(m.catalog_item for m in self._manifests)

    def build_discovery_catalog(
        self,
        *,
        canonical_entity_types: AbstractSet[str] = frozenset(),
        source_entity_mappings: Mapping[tuple[str, str], str] | None = None,
    ) -> ManifestDiscoveryCatalog:
        return ManifestDiscoveryCatalog(
            connectors=self.catalog_items(),
            canonical_entity_types=canonical_entity_types,
            source_entity_mappings=source_entity_mappings,
        )


def build_builtin_manifest_registry() -> ConnectorManifestRegistry:
    """Return a fresh ``ConnectorManifestRegistry`` loaded with all 16 built-in manifests."""
    return ConnectorManifestRegistry(BUILTIN_CONNECTOR_MANIFESTS)


__all__ = [
    "BUILTIN_CONNECTOR_MANIFESTS",
    "ConnectorManifestRegistry",
    "build_builtin_manifest_registry",
]
