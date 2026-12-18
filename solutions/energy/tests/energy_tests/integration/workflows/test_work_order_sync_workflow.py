"""Temporal time-skipping & Replayer determinism tests for WorkOrderSyncWorkflow."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from temporalio.testing import WorkflowEnvironment

from energy.entities.models import (
    GemEntityType,
    WorkOrder,
    WorkOrderPriority,
    WorkOrderStatus,
)
from energy.workflows.activities import (
    GemCrosswalkActivities,
    WorkOrderSyncActivities,
)
from energy.workflows.contracts import WorkOrderSyncInput
from energy.workflows.definitions import (
    ENERGY_PASSTHROUGH_MODULES,
    WorkOrderSyncWorkflow,
)
from energy.workflows.gateways.enterprise import ErpConnectorRegistry
from entity_map import (
    EntityMapIdPrefix,
    GlobalEntityMapEntry,
)
from seedwork import generate_id
from temporal import (
    WorkflowCatalog,
    WorkflowTaskQueue,
    build_default_worker,
    replay_workflow_history_json,
)

from ._fakes import FakeErpConnector, InMemoryGemRepo, InMemoryWorkOrderRepo


@pytest.mark.narrow_integration
async def test_work_order_sync_workflow_uses_existing_gem_parent_link() -> None:
    t0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    wko = WorkOrder.create(
        external_work_order_id="FSM-10",
        service_point_id="SP-LINKED",
        work_type="OUTAGE_PATROL",
        status=WorkOrderStatus.OPEN,
        priority=WorkOrderPriority.EMERGENCY,
        created_at_utc=t0,
        meter_serial="M-10",
    ).unwrap()
    gem_entry = GlobalEntityMapEntry(
        id=generate_id(EntityMapIdPrefix.GLOBAL_ENTITY_MAP),
        entity_type=GemEntityType.SERVICE_POINT,
        canonical_id="SP-LINKED",
        external_system="sap_isu",
        external_id="SAP-SP-10",
        created_at_utc=t0,
        updated_at_utc=t0,
    )
    erp = FakeErpConnector()
    gem_acts = GemCrosswalkActivities(gem_repo=InMemoryGemRepo([gem_entry]))
    wko_acts = WorkOrderSyncActivities(
        work_order_repo=InMemoryWorkOrderRepo([wko]),
        erp_registry=ErpConnectorRegistry((erp,)),
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        worker = build_default_worker(
            client=env.client,
            activity_handlers=(gem_acts, wko_acts),
            workflow_catalog=WorkflowCatalog.from_workflows((WorkOrderSyncWorkflow,)),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with worker:
            handle = await env.client.start_workflow(
                WorkOrderSyncWorkflow.run,
                WorkOrderSyncInput(
                    work_order_id=wko.id,
                    target_system="sap_isu",
                    idempotency_key="idem:wko:10",
                    required_service_point_id="SP-LINKED",
                ),
                id="wko-sync-10",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            outcome = await handle.result()
            assert not outcome.parent_wait_timed_out
            assert outcome.external_entity_id == f"SAP-WO-{wko.id}"
            assert erp.synced_calls[-1] == ("WORK_ORDER", wko.id, "SAP-SP-10")

            history = await handle.fetch_history()
            replay_res = await replay_workflow_history_json(
                workflows=(WorkOrderSyncWorkflow,),
                workflow_id="wko-sync-10",
                history_json=history.to_json(),
                passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
            )
            assert replay_res.is_ok
