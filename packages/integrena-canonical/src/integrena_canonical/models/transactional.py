"""Transactional utility sync models (CIS/ERP Service Orders, Work Orders, Crosswalk)."""

from __future__ import annotations

from dataclasses import dataclass, field

from integrena_canonical.types import JsonDict


@dataclass(frozen=True)
class CrosswalkLink:
    """Cross-system external ID mapping linking CIS, SAP IS-U, MDM, and HES identifiers."""

    entity_type: str
    internal_id: str
    external_system: str
    external_id: str


@dataclass(frozen=True)
class ServiceOrder:
    """Utility CIS service order (Move-In, Move-Out, Meter Swap, Connect/Disconnect)."""

    service_order_id: str
    service_point_id: str
    order_type: str
    meter_serial: str | None = None


@dataclass(frozen=True)
class WorkOrder:
    """Field service work order synchronized between CIS/ERP and Maximo/SAP PM."""

    work_order_id: str
    service_point_id: str
    status: str
    payload: JsonDict = field(default_factory=dict)
