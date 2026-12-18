"""Unit tests for ServiceOrderSyncActivities."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from temporalio.exceptions import ApplicationError

from energy.entities.models import (
    ServiceOrder,
    ServiceOrderStatus,
    ServiceOrderType,
)
from energy.workflows.activities import ServiceOrderSyncActivities
from energy.workflows.contracts import SyncServiceOrderActivityRequestDto
from energy.workflows.gateways.enterprise import ErpConnectorRegistry

from ._fakes import FakeErpConnector, InMemoryServiceOrderRepo


@pytest.mark.unit
async def test_service_order_sync_activity_delivers_canonical_order() -> None:
    t0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    sro = ServiceOrder.create(
        external_order_id="CIS-1",
        service_point_id="SP-1",
        order_type=ServiceOrderType.MOVE_IN,
        status=ServiceOrderStatus.VALIDATED,
        requested_at_utc=t0,
        meter_serial="M-1",
    ).unwrap()
    erp = FakeErpConnector()
    acts = ServiceOrderSyncActivities(
        service_order_repo=InMemoryServiceOrderRepo([sro]),
        erp_registry=ErpConnectorRegistry((erp,)),
    )
    res = await acts.sync_service_order(
        SyncServiceOrderActivityRequestDto(
            service_order_id=sro.id,
            target_system="sap_isu",
            idempotency_key="idem:sro:1",
            external_service_point_id="SAP-SP-1",
        )
    )
    assert res.external_entity_id == f"SAP-SO-{sro.id}"
    assert erp.synced_calls == [("SERVICE_ORDER", sro.id, "SAP-SP-1")]


@pytest.mark.unit
async def test_service_order_sync_activity_fails_non_retryable_when_missing() -> None:
    acts = ServiceOrderSyncActivities(
        service_order_repo=InMemoryServiceOrderRepo(),
        erp_registry=ErpConnectorRegistry((FakeErpConnector(),)),
    )
    with pytest.raises(ApplicationError) as exc:
        await acts.sync_service_order(
            SyncServiceOrderActivityRequestDto(
                service_order_id="ig_sro_missing",
                target_system="sap_isu",
                idempotency_key="idem:sro:missing",
            )
        )
    assert exc.value.non_retryable
    assert exc.value.type == "ENTITY_NOT_FOUND"


@pytest.mark.unit
async def test_service_order_sync_activity_rejects_mismatched_target_system() -> None:
    acts = ServiceOrderSyncActivities(
        service_order_repo=InMemoryServiceOrderRepo(),
        erp_registry=ErpConnectorRegistry((FakeErpConnector(target_system="sap_isu"),)),
    )
    with pytest.raises(ApplicationError) as exc:
        await acts.sync_service_order(
            SyncServiceOrderActivityRequestDto(
                service_order_id="ig_sro_1",
                target_system="oracle_ccb",
                idempotency_key="idem:sro:mismatch",
            )
        )
    assert exc.value.non_retryable
    assert exc.value.type == "UNSUPPORTED_TARGET_SYSTEM"


@pytest.mark.unit
async def test_service_order_sync_activity_routes_to_selected_cis_in_multi_erp_cell() -> None:
    t0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    sro = ServiceOrder.create(
        external_order_id="CIS-2",
        service_point_id="SP-2",
        order_type=ServiceOrderType.MOVE_IN,
        status=ServiceOrderStatus.VALIDATED,
        requested_at_utc=t0,
        meter_serial="M-2",
    ).unwrap()
    sap = FakeErpConnector(target_system="sap_isu")
    ccb = FakeErpConnector(target_system="oracle_ccb")
    acts = ServiceOrderSyncActivities(
        service_order_repo=InMemoryServiceOrderRepo([sro]),
        erp_registry=ErpConnectorRegistry((sap, ccb)),
    )
    await acts.sync_service_order(
        SyncServiceOrderActivityRequestDto(
            service_order_id=sro.id,
            target_system="oracle_ccb",
            idempotency_key="idem:sro:ccb-1",
            external_service_point_id="CCB-SP-2",
        )
    )
    assert ccb.synced_calls == [("SERVICE_ORDER", sro.id, "CCB-SP-2")]
    assert sap.synced_calls == []
