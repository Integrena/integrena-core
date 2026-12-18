"""Unit tests for ErpConnectorRegistry open-closed multi-ERP/FSM routing."""

from __future__ import annotations

import pytest

from energy.entities.models import (
    MeterAsset,
    MeterHesBinding,
    ServiceOrder,
    TargetSystem,
    WorkOrder,
)
from energy.workflows.gateways.enterprise import ErpConnectorRegistry
from energy.workflows.gateways.ports import ErpSyncResult
from seedwork import DomainError, Result


class _StubErpConnector:
    def __init__(self, system: str) -> None:
        self._system = system

    @property
    def target_system(self) -> str:
        return self._system

    async def sync_service_order(
        self,
        order: ServiceOrder,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
    ) -> Result[ErpSyncResult, DomainError]:
        _ = (order, idempotency_key, external_service_point_id)
        return Result.ok(ErpSyncResult(external_entity_id="ok"))

    async def sync_work_order(
        self,
        order: WorkOrder,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
    ) -> Result[ErpSyncResult, DomainError]:
        _ = (order, idempotency_key, external_service_point_id)
        return Result.ok(ErpSyncResult(external_entity_id="ok"))

    async def sync_meter_asset(
        self,
        asset: MeterAsset,
        *,
        idempotency_key: str,
        external_service_point_id: str | None = None,
        correlation_id: str | None = None,
        hes_binding: MeterHesBinding | None = None,
    ) -> Result[ErpSyncResult, DomainError]:
        _ = (asset, idempotency_key, external_service_point_id, correlation_id, hes_binding)
        return Result.ok(ErpSyncResult(external_entity_id="ok"))


@pytest.mark.unit
def test_erp_connector_registry_resolves_multi_erp_fsm_systems() -> None:
    sap = _StubErpConnector(TargetSystem.SAP_ISU.value)
    maximo = _StubErpConnector("maximo")
    registry = ErpConnectorRegistry((sap, maximo))

    assert registry.registered_systems == ("maximo", "sap_isu")
    assert registry.resolve(TargetSystem.SAP_ISU).unwrap() is sap
    assert registry.resolve("  MAXIMO ").unwrap() is maximo


@pytest.mark.unit
def test_erp_connector_registry_rejects_blank_key() -> None:
    registry = ErpConnectorRegistry()
    blank = registry.register(_StubErpConnector(" "))
    assert blank.is_err
    assert blank.unwrap_err().code == "INVALID_ERP_SYSTEM_KEY"
    assert blank.unwrap_err().retryable is False

    rep = registry.register_or_replace(_StubErpConnector(""))
    assert rep.is_err
    assert rep.unwrap_err().code == "INVALID_ERP_SYSTEM_KEY"


@pytest.mark.unit
def test_erp_connector_registry_rejects_duplicate_registration() -> None:
    sap_a = _StubErpConnector("sap_isu")
    sap_b = _StubErpConnector("SAP_ISU")
    registry = ErpConnectorRegistry((sap_a,))

    dup = registry.register(sap_b)
    assert dup.is_err
    assert dup.unwrap_err().code == "DUPLICATE_ERP_SYSTEM_KEY"

    with pytest.raises(ValueError, match="already registered"):
        ErpConnectorRegistry((sap_a, sap_b))


@pytest.mark.unit
def test_erp_connector_registry_replaces_existing_connector() -> None:
    sap_v1 = _StubErpConnector("sap_isu")
    sap_v2 = _StubErpConnector("sap_isu")
    registry = ErpConnectorRegistry((sap_v1,))

    assert registry.register_or_replace(sap_v2).is_ok
    assert registry.resolve("sap_isu").unwrap() is sap_v2


@pytest.mark.unit
def test_erp_connector_registry_fails_closed_for_unknown_system() -> None:
    registry = ErpConnectorRegistry((_StubErpConnector("sap_isu"),))
    missing = registry.resolve("oracle_ccb")
    assert missing.is_err
    err = missing.unwrap_err()
    assert err.code == "UNSUPPORTED_TARGET_SYSTEM"
    assert err.retryable is False
    assert err.remediation_hint
