"""Declarative Energy HES, MDM, and ERP connector manifest validation and registry loader."""

from __future__ import annotations

import json
import math
from collections.abc import Callable, Mapping
from pathlib import Path
from types import MappingProxyType

import structlog

from delivery_ledger import DeliveryExecutorPort
from energy.workflows.gateways.enterprise import (
    ErpConnectorRegistry,
    ItronEeMdmEgressAdapter,
    MdmEgressRegistry,
    OracleMdmEgressAdapter,
    SapIsuErpConnector,
)
from energy.workflows.gateways.hes import (
    HesConnectorRegistry,
    ItronOpenWayHesConnector,
    LandisGyrHesConnector,
    SensusFlexNetHesConnector,
    SiemensEnergyIpHesConnector,
    ZonosHesConnector,
)
from energy.workflows.gateways.ports import ErpConnectorPort, HesConnectorPort, MdmEgressPort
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


_HesFactory = Callable[
    [Mapping[str, object], str, HttpClientPort, SoapClientPort, DeliveryExecutorPort],
    HesConnectorPort,
]

_HES_CONNECTOR_FACTORIES: Mapping[str, _HesFactory] = MappingProxyType(
    {
        "landis_gyr": lambda cfg, v, http, _soap, deliv: LandisGyrHesConnector(
            base_url=_req_url(cfg, "base_url", label=f"hes.{v}"),
            http_client=http,
            delivery_executor=deliv,
        ),
        "itron": lambda cfg, v, _http, soap, deliv: ItronOpenWayHesConnector(
            endpoint_url=_req_url(cfg, "endpoint_url", label=f"hes.{v}"),
            soap_client=soap,
            delivery_executor=deliv,
        ),
        "zonos": lambda cfg, v, http, _soap, deliv: ZonosHesConnector(
            base_url=_req_url(cfg, "base_url", label=f"hes.{v}"),
            http_client=http,
            delivery_executor=deliv,
        ),
        "siemens": lambda cfg, v, http, _soap, deliv: SiemensEnergyIpHesConnector(
            base_url=_req_url(cfg, "base_url", label=f"hes.{v}"),
            http_client=http,
            delivery_executor=deliv,
        ),
        "sensus": lambda cfg, v, http, _soap, deliv: SensusFlexNetHesConnector(
            base_url=_req_url(cfg, "base_url", label=f"hes.{v}"),
            http_client=http,
            delivery_executor=deliv,
        ),
    }
)

_MdmFactory = Callable[
    [
        Mapping[str, object],
        str,
        HttpClientPort,
        SoapClientPort,
        ClaimCheckPort,
        DeliveryExecutorPort,
    ],
    MdmEgressPort,
]

_MDM_EGRESS_FACTORIES: Mapping[str, _MdmFactory] = MappingProxyType(
    {
        "oracle_mdm": lambda cfg, s, http, _soap, cc, deliv: OracleMdmEgressAdapter(
            endpoint_url=_req_url(cfg, "endpoint_url", label=f"mdm.{s}"),
            http_client=http,
            claim_check_router=cc,
            delivery_executor=deliv,
        ),
        "itron_ee": lambda cfg, s, _http, soap, cc, deliv: ItronEeMdmEgressAdapter(
            endpoint_url=_req_url(cfg, "endpoint_url", label=f"mdm.{s}"),
            soap_client=soap,
            claim_check_router=cc,
            delivery_executor=deliv,
        ),
    }
)

_ErpFactory = Callable[
    [
        Mapping[str, object],
        str,
        HttpClientPort,
        DeliveryExecutorPort,
        GlobalEntityMapRepositoryPort,
    ],
    ErpConnectorPort,
]

_ERP_CONNECTOR_FACTORIES: Mapping[str, _ErpFactory] = MappingProxyType(
    {
        "sap_isu": lambda cfg, e, http, deliv, gem: SapIsuErpConnector(
            base_url=_req_url(cfg, "base_url", label=f"erp.{e}"),
            http_client=http,
            delivery_executor=deliv,
            gem_repo=gem,
        ),
    }
)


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
        factory = _HES_CONNECTOR_FACTORIES.get(v)
        if factory is not None:
            hes_connectors.append(factory(raw_cfg, v, http_client, soap_client, delivery_executor))

    mdm_adapters: list[MdmEgressPort] = []
    mdm_section = _get_manifest_section(parsed, "mdm")
    for system_key, raw_cfg in mdm_section.items():
        if not isinstance(raw_cfg, dict):
            continue
        s = str(system_key).strip().lower()
        mdm_factory = _MDM_EGRESS_FACTORIES.get(s)
        if mdm_factory is not None:
            mdm_adapters.append(
                mdm_factory(
                    raw_cfg,
                    s,
                    http_client,
                    soap_client,
                    claim_check_router,
                    delivery_executor,
                )
            )

    erp_connectors: list[ErpConnectorPort] = []
    erp_section = _get_manifest_section(parsed, "erp")
    for erp_key, raw_cfg in erp_section.items():
        if not isinstance(raw_cfg, dict):
            continue
        e = str(erp_key).strip().lower()
        erp_factory = _ERP_CONNECTOR_FACTORIES.get(e)
        if erp_factory is not None:
            erp_connectors.append(
                erp_factory(
                    raw_cfg,
                    e,
                    http_client,
                    delivery_executor,
                    gem_repo,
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
