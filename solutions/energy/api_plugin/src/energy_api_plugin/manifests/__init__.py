"""Declarative Energy vertical connector manifests."""

from __future__ import annotations

from connections import ConnectorCatalogItemDto
from energy_api_plugin.manifests.erp import (
    ERP_CONNECTOR_MANIFESTS,
    ORACLE_CCB_MANIFEST,
    SAP_ISU_MANIFEST,
)
from energy_api_plugin.manifests.gis import ESRI_GIS_MANIFEST, GIS_CONNECTOR_MANIFESTS
from energy_api_plugin.manifests.hes import (
    HES_CONNECTOR_MANIFESTS,
    ITRON_MANIFEST,
    LANDIS_GYR_MANIFEST,
    SENSUS_MANIFEST,
    SIEMENS_MANIFEST,
    ZONOS_MANIFEST,
)
from energy_api_plugin.manifests.mdm import (
    ITRON_EE_MANIFEST,
    MDM_CONNECTOR_MANIFESTS,
    ORACLE_MDM_MANIFEST,
)
from energy_api_plugin.manifests.oms import (
    IBM_MAXIMO_MANIFEST,
    OMS_CONNECTOR_MANIFESTS,
    UTILITY_OMS_MANIFEST,
)

ENERGY_CONNECTOR_CATALOG: tuple[ConnectorCatalogItemDto, ...] = (
    *HES_CONNECTOR_MANIFESTS,
    *MDM_CONNECTOR_MANIFESTS,
    *ERP_CONNECTOR_MANIFESTS,
    *GIS_CONNECTOR_MANIFESTS,
    *OMS_CONNECTOR_MANIFESTS,
)

__all__ = [
    "ENERGY_CONNECTOR_CATALOG",
    "ERP_CONNECTOR_MANIFESTS",
    "ESRI_GIS_MANIFEST",
    "GIS_CONNECTOR_MANIFESTS",
    "HES_CONNECTOR_MANIFESTS",
    "IBM_MAXIMO_MANIFEST",
    "ITRON_EE_MANIFEST",
    "ITRON_MANIFEST",
    "LANDIS_GYR_MANIFEST",
    "MDM_CONNECTOR_MANIFESTS",
    "OMS_CONNECTOR_MANIFESTS",
    "ORACLE_CCB_MANIFEST",
    "ORACLE_MDM_MANIFEST",
    "SAP_ISU_MANIFEST",
    "SENSUS_MANIFEST",
    "SIEMENS_MANIFEST",
    "UTILITY_OMS_MANIFEST",
    "ZONOS_MANIFEST",
]
