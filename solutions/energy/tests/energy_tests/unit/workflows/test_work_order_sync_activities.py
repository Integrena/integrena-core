"""Unit tests for WorkOrderSyncActivities."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from temporalio.exceptions import ApplicationError

from energy.entities.models import (
    WorkOrder,
    WorkOrderPriority,
    WorkOrderStatus,
)
from energy.workflows.activities import WorkOrderSyncActivities
from energy.workflows.contracts import SyncWorkOrderActivityRequestDto
from energy.workflows.gateways.enterprise import ErpConnectorRegistry

from ._fakes import FakeErpConnector, InMemoryWorkOrderRepo


@pytest.mark.unit
async def test_work_order_sync_activity_delivers_canonical_work_order() -> None:
    t0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    wko = WorkOrder.create(
        external_work_order_id="FSM-1",
        service_point_id="SP-1",
        work_type="METER_INSPECT",
        status=WorkOrderStatus.OPEN,
        priority=WorkOrderPriority.URGENT,
        created_at_utc=t0,
        meter_serial="M-1",
    ).unwrap()
    erp = FakeErpConnector()
    acts = WorkOrderSyncActivities(
        work_order_repo=InMemoryWorkOrderRepo([wko]),
        erp_registry=ErpConnectorRegistry((erp,)),
    )
    res = await acts.sync_work_order(
        SyncWorkOrderActivityRequestDto(
            work_order_id=wko.id,
            target_system="sap_isu",
            idempotency_key="idem:wko:1",
            external_service_point_id="SAP-SP-1",
        )
    )
    assert res.external_entity_id == f"SAP-WO-{wko.id}"
    assert erp.synced_calls == [("WORK_ORDER", wko.id, "SAP-SP-1")]


@pytest.mark.unit
async def test_work_order_sync_activity_fails_non_retryable_when_missing() -> None:
    acts = WorkOrderSyncActivities(
        work_order_repo=InMemoryWorkOrderRepo(),
        erp_registry=ErpConnectorRegistry((FakeErpConnector(),)),
    )
    with pytest.raises(ApplicationError) as exc:
        await acts.sync_work_order(
            SyncWorkOrderActivityRequestDto(
                work_order_id="ig_wko_missing",
                target_system="sap_isu",
                idempotency_key="idem:wko:missing",
            )
        )
    assert exc.value.non_retryable
    assert exc.value.type == "ENTITY_NOT_FOUND"


@pytest.mark.unit
async def test_work_order_sync_activity_rejects_mismatched_target_system() -> None:
    acts = WorkOrderSyncActivities(
        work_order_repo=InMemoryWorkOrderRepo(),
        erp_registry=ErpConnectorRegistry((FakeErpConnector(target_system="sap_isu"),)),
    )
    with pytest.raises(ApplicationError) as exc:
        await acts.sync_work_order(
            SyncWorkOrderActivityRequestDto(
                work_order_id="ig_wko_1",
                target_system="maximo",
                idempotency_key="idem:wko:mismatch",
            )
        )
    assert exc.value.non_retryable
    assert exc.value.type == "UNSUPPORTED_TARGET_SYSTEM"
