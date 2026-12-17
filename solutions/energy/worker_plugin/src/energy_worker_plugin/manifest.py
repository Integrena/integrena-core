"""Declarative Energy HES, MDM, and ERP connector manifest validation and registry loader."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from pathlib import Path

import structlog

from delivery_ledger import DeliveryExecutorPort
from energy_connectors.enterprise import (
    ErpConnectorRegistry,
    ItronEeMdmEgressAdapter,
    MdmEgressRegistry,
    OracleMdmEgressAdapter,
    SapIsuErpConnector,
)
from energy_connectors.hes import (
    HesConnectorRegistry,
    ItronOpenWayHesConnector,
    LandisGyrHesConnector,
    SensusFlexNetHesConnector,
    SiemensEnergyIpHesConnector,
    ZonosHesConnector,
)
from energy_connectors.ports import ErpConnectorPort, HesConnectorPort, MdmEgressPort
from entity_map import GlobalEntityMapRepositoryPort
from http_client import HttpClientPort, SoapClientPort, validate_endpoint_url_format
from storage import ClaimCheckPort

logger = structlog.get_logger(__name__)

_SUPPORTED_HES_URL_KEYS: Mapping[str, str] = {
    "landis_gyr": "base_url",
    "itron": "endpoint_url",
    "zonos": "base_url",
    "siemens": "base_url",
    "sensus": "base_url",
}
_SUPPORTED_MDM_URL_KEYS: Mapping[str, str] = {
    "oracle_mdm": "endpoint_url",
    "itron_ee": "endpoint_url",
}
_SUPPORTED_ERP_URL_KEYS: Mapping[str, str] = {
    "sap_isu": "base_url",
}


def _req_url(section: Mapping[str, object], key: str, *, label: str) -> str:
    val = section.get(key)
    if not isinstance(val, str) or not val.strip():
        raise ValueError(f"Connector manifest '{label}.{key}' must be a non-empty URL string.")
    return validate_endpoint_url_format(val.strip(), field_name=f"{label}.{key}")


def _parse_positive_rps(raw_rps: object, *, label: str) -> float:
    if (
        isinstance(raw_rps, bool)
        or not isinstance(raw_rps, int | float)
        or not math.isfinite(float(raw_rps))
        or float(raw_rps) <= 0.0
    ):
        raise ValueError(f"Connector manifest '{label}.max_rps' must be a finite number > 0.")
    return float(raw_rps)


def _get_manifest_section(parsed: Mapping[str, object], section_name: str) -> Mapping[str, object]:
    raw_section = parsed.get(section_name)
    if raw_section is None:
        return {}
    if not isinstance(raw_section, dict):
        raise ValueError(f"Connector manifest '{section_name}' section must be a JSON object.")
    return raw_section


def validate_energy_connector_manifest_file(manifest_path: Path) -> dict[str, object]:
    """Validate Energy connector manifest JSON structure, supported systems, and URLs without I/O."""
    parsed: object = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(parsed, dict):
        raise ValueError("Connector manifest root must be a JSON object.")

    for section_name, expected_keys, label in (
        ("hes", _SUPPORTED_HES_URL_KEYS, "HES vendor"),
        ("mdm", _SUPPORTED_MDM_URL_KEYS, "MDM system"),
        ("erp", _SUPPORTED_ERP_URL_KEYS, "ERP system"),
    ):
        section = _get_manifest_section(parsed, section_name)
        seen_keys: set[str] = set()
        for raw_key, raw_cfg in section.items():
            if not isinstance(raw_cfg, dict):
                raise ValueError(
                    f"Connector manifest '{section_name}.{raw_key}' must be a JSON object."
                )
            norm = str(raw_key).strip().lower()
            if norm in seen_keys:
                raise ValueError(
                    f"Duplicate {label} '{norm}' in connector manifest '{section_name}' section."
                )
            seen_keys.add(norm)
            url_key = expected_keys.get(norm)
            if url_key is None:
                raise ValueError(f"Unsupported {label} '{norm}' in connector manifest.")
            _req_url(raw_cfg, url_key, label=f"{section_name}.{norm}")
            raw_rps = raw_cfg.get("max_rps")
            if raw_rps is not None:
                _parse_positive_rps(raw_rps, label=f"{section_name}.{norm}")

    return {str(k): v for k, v in parsed.items()}


def extract_energy_egress_rate_limits(parsed_manifest: Mapping[str, object]) -> dict[str, float]:
    """Extract validated per-slug egress RPS ceilings from a parsed connector manifest."""
    rate_limits: dict[str, float] = {}
    for section_name in ("hes", "mdm", "erp"):
        section = _get_manifest_section(parsed_manifest, section_name)
        for raw_slug, raw_cfg in section.items():
            if isinstance(raw_cfg, dict) and raw_cfg.get("max_rps") is not None:
                norm = str(raw_slug).strip().lower()
                rate_limits[norm] = _parse_positive_rps(
                    raw_cfg["max_rps"], label=f"{section_name}.{norm}"
                )
    return rate_limits


def load_energy_connector_registries_from_manifest(
    manifest_path: Path,
    *,
    http_client: HttpClientPort,
    soap_client: SoapClientPort,
    claim_check_router: ClaimCheckPort,
    delivery_executor: DeliveryExecutorPort,
    gem_repo: GlobalEntityMapRepositoryPort,
    parsed_manifest: Mapping[str, object] | None = None,
) -> tuple[HesConnectorRegistry, MdmEgressRegistry, ErpConnectorRegistry]:
    """Build concrete HES, MDM, and ERP connector registries from a declarative JSON manifest."""
    parsed = (
        dict(parsed_manifest)
        if parsed_manifest is not None
        else validate_energy_connector_manifest_file(manifest_path)
    )

    hes_connectors: list[HesConnectorPort] = []
    hes_section = _get_manifest_section(parsed, "hes")
    for vendor_key, raw_cfg in hes_section.items():
        if not isinstance(raw_cfg, dict):
            continue
        v = str(vendor_key).strip().lower()
        if v == "landis_gyr":
            hes_connectors.append(
                LandisGyrHesConnector(
                    base_url=_req_url(raw_cfg, "base_url", label=f"hes.{v}"),
                    http_client=http_client,
                    delivery_executor=delivery_executor,
                )
            )
        elif v == "itron":
            hes_connectors.append(
                ItronOpenWayHesConnector(
                    endpoint_url=_req_url(raw_cfg, "endpoint_url", label=f"hes.{v}"),
                    soap_client=soap_client,
                    delivery_executor=delivery_executor,
                )
            )
        elif v == "zonos":
            hes_connectors.append(
                ZonosHesConnector(
                    base_url=_req_url(raw_cfg, "base_url", label=f"hes.{v}"),
                    http_client=http_client,
                    delivery_executor=delivery_executor,
                )
            )
        elif v == "siemens":
            hes_connectors.append(
                SiemensEnergyIpHesConnector(
                    base_url=_req_url(raw_cfg, "base_url", label=f"hes.{v}"),
                    http_client=http_client,
                    delivery_executor=delivery_executor,
                )
            )
        elif v == "sensus":
            hes_connectors.append(
                SensusFlexNetHesConnector(
                    base_url=_req_url(raw_cfg, "base_url", label=f"hes.{v}"),
                    http_client=http_client,
                    delivery_executor=delivery_executor,
                )
            )

    mdm_adapters: list[MdmEgressPort] = []
    mdm_section = _get_manifest_section(parsed, "mdm")
    for system_key, raw_cfg in mdm_section.items():
        if not isinstance(raw_cfg, dict):
            continue
        s = str(system_key).strip().lower()
        if s == "oracle_mdm":
            mdm_adapters.append(
                OracleMdmEgressAdapter(
                    endpoint_url=_req_url(raw_cfg, "endpoint_url", label=f"mdm.{s}"),
                    http_client=http_client,
                    claim_check_router=claim_check_router,
                    delivery_executor=delivery_executor,
                )
            )
        elif s == "itron_ee":
            mdm_adapters.append(
                ItronEeMdmEgressAdapter(
                    endpoint_url=_req_url(raw_cfg, "endpoint_url", label=f"mdm.{s}"),
                    soap_client=soap_client,
                    claim_check_router=claim_check_router,
                    delivery_executor=delivery_executor,
                )
            )

    erp_connectors: list[ErpConnectorPort] = []
    erp_section = _get_manifest_section(parsed, "erp")
    for erp_key, raw_cfg in erp_section.items():
        if not isinstance(raw_cfg, dict):
            continue
        e = str(erp_key).strip().lower()
        if e == "sap_isu":
            erp_connectors.append(
                SapIsuErpConnector(
                    base_url=_req_url(raw_cfg, "base_url", label=f"erp.{e}"),
                    http_client=http_client,
                    delivery_executor=delivery_executor,
                    gem_repo=gem_repo,
                )
            )

    logger.info(
        "energy_worker_connector_manifest_loaded",
        hes_count=len(hes_connectors),
        mdm_count=len(mdm_adapters),
        erp_count=len(erp_connectors),
    )
    return (
        HesConnectorRegistry(hes_connectors),
        MdmEgressRegistry(mdm_adapters),
        ErpConnectorRegistry(erp_connectors),
    )
