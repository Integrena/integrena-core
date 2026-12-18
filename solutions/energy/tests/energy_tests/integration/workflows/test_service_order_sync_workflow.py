"""Temporal time-skipping & Replayer determinism tests for ServiceOrderSyncWorkflow."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from temporalio.testing import WorkflowEnvironment

from energy.entities.models import (
    ServiceOrder,
    ServiceOrderStatus,
    ServiceOrderType,
)
from energy.workflows.activities import (
    GemCrosswalkActivities,
    ServiceOrderSyncActivities,
)
from energy.workflows.contracts import (
    ParentLinkedSignal,
    ServiceOrderSyncInput,
)
from energy.workflows.definitions import (
    ENERGY_PASSTHROUGH_MODULES,
    ServiceOrderSyncWorkflow,
)
from energy.workflows.gateways.enterprise import ErpConnectorRegistry
from temporal import (
    WorkflowCatalog,
    WorkflowTaskQueue,
    build_default_worker,
    replay_workflow_history_json,
)

from ._fakes import FakeErpConnector, InMemoryGemRepo, InMemoryServiceOrderRepo


@pytest.mark.narrow_integration
async def test_service_order_sync_workflow_filters_parent_signal_before_sync() -> None:
    t0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    sro = ServiceOrder.create(
        external_order_id="CIS-WAIT-1",
        service_point_id="SP-MISSING",
        order_type=ServiceOrderType.MOVE_IN,
        status=ServiceOrderStatus.VALIDATED,
        requested_at_utc=t0,
        meter_serial="M-1",
    ).unwrap()
    erp = FakeErpConnector()
    gem_acts = GemCrosswalkActivities(gem_repo=InMemoryGemRepo())
    sro_acts = ServiceOrderSyncActivities(
        service_order_repo=InMemoryServiceOrderRepo([sro]),
        erp_registry=ErpConnectorRegistry((erp,)),
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        worker = build_default_worker(
            client=env.client,
            activity_handlers=(gem_acts, sro_acts),
            workflow_catalog=WorkflowCatalog.from_workflows((ServiceOrderSyncWorkflow,)),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with worker:
            handle = await env.client.start_workflow(
                ServiceOrderSyncWorkflow.run,
                ServiceOrderSyncInput(
                    service_order_id=sro.id,
                    target_system="sap_isu",
                    idempotency_key="idem:sro:wait-1",
                    required_service_point_id="SP-MISSING",
                    parent_wait_timeout_seconds=300,
                ),
                id="sro-sync-wait-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            # Wrong target_system and wrong canonical_id signals MUST be ignored
            await handle.signal(
                ServiceOrderSyncWorkflow.parent_entity_linked,
                ParentLinkedSignal(
                    "SERVICE_POINT", "SP-MISSING", "ORACLE-SP-999", target_system="oracle_ccb"
                ),
            )
            await handle.signal(
                ServiceOrderSyncWorkflow.parent_entity_linked,
                ParentLinkedSignal(
                    "SERVICE_POINT", "SP-OTHER", "SAP-SP-WRONG", target_system="sap_isu"
                ),
            )
            # Matching signal unblocks workflow
            await handle.signal(
                ServiceOrderSyncWorkflow.parent_entity_linked,
                ParentLinkedSignal(
                    "SERVICE_POINT", "SP-MISSING", "SAP-SP-777", target_system="sap_isu"
                ),
            )
            outcome = await handle.result()
            assert not outcome.parent_wait_timed_out
            assert outcome.external_entity_id == f"SAP-SO-{sro.id}"
            assert erp.synced_calls[-1] == ("SERVICE_ORDER", sro.id, "SAP-SP-777")

            history = await handle.fetch_history()
            replay_res = await replay_workflow_history_json(
                workflows=(ServiceOrderSyncWorkflow,),
                workflow_id="sro-sync-wait-1",
                history_json=history.to_json(),
                passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
            )
            assert replay_res.is_ok


@pytest.mark.narrow_integration
async def test_service_order_sync_workflow_times_out_when_parent_never_links() -> None:
    t0 = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    sro = ServiceOrder.create(
        external_order_id="CIS-WAIT-2",
        service_point_id="SP-NEVER",
        order_type=ServiceOrderType.MOVE_IN,
        status=ServiceOrderStatus.VALIDATED,
        requested_at_utc=t0,
        meter_serial="M-1",
    ).unwrap()
    gem_acts = GemCrosswalkActivities(gem_repo=InMemoryGemRepo())
    sro_acts = ServiceOrderSyncActivities(
        service_order_repo=InMemoryServiceOrderRepo([sro]),
        erp_registry=ErpConnectorRegistry((FakeErpConnector(),)),
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        worker = build_default_worker(
            client=env.client,
            activity_handlers=(gem_acts, sro_acts),
            workflow_catalog=WorkflowCatalog.from_workflows((ServiceOrderSyncWorkflow,)),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with worker:
            timed_out = await env.client.execute_workflow(
                ServiceOrderSyncWorkflow.run,
                ServiceOrderSyncInput(
                    service_order_id=sro.id,
                    target_system="sap_isu",
                    idempotency_key="idem:sro:timeout",
                    required_service_point_id="SP-NEVER",
                    parent_wait_timeout_seconds=10,
                ),
                id="sro-sync-timeout-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            assert timed_out.parent_wait_timed_out
            assert timed_out.external_entity_id is None
