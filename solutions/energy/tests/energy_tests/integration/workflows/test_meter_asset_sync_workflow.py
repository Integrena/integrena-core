"""Temporal time-skipping & Replayer determinism tests for MeterAssetSyncWorkflow."""

from __future__ import annotations

import pytest
from temporalio.testing import WorkflowEnvironment

from energy.entities.models import HesVendor
from energy.workflows.activities import (
    GemCrosswalkActivities,
    MeterAssetSyncActivities,
)
from energy.workflows.contracts import MeterAssetSyncInput
from energy.workflows.definitions import (
    ENERGY_PASSTHROUGH_MODULES,
    MeterAssetSyncWorkflow,
)
from energy.workflows.gateways.enterprise import ErpConnectorRegistry
from temporal import (
    WorkflowCatalog,
    WorkflowTaskQueue,
    build_default_worker,
    replay_workflow_history_json,
)

from ._fakes import FakeErpConnector, InMemoryGemRepo, InMemoryMeterAssetRepo, make_meter_asset


@pytest.mark.narrow_integration
async def test_meter_asset_sync_workflow_delivers_directly_without_parent() -> None:
    asset = make_meter_asset("M-WF-1", HesVendor.ITRON, "itron-north")
    erp = FakeErpConnector()
    gem_acts = GemCrosswalkActivities(gem_repo=InMemoryGemRepo())
    mtr_acts = MeterAssetSyncActivities(
        meter_asset_repo=InMemoryMeterAssetRepo([asset]),
        erp_registry=ErpConnectorRegistry((erp,)),
    )

    async with await WorkflowEnvironment.start_time_skipping() as env:
        worker = build_default_worker(
            client=env.client,
            activity_handlers=(gem_acts, mtr_acts),
            workflow_catalog=WorkflowCatalog.from_workflows((MeterAssetSyncWorkflow,)),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with worker:
            handle = await env.client.start_workflow(
                MeterAssetSyncWorkflow.run,
                MeterAssetSyncInput(
                    meter_serial="M-WF-1",
                    target_system="sap_isu",
                    idempotency_key="idem:mtr:wf-1",
                    correlation_id="corr-mtr-wf-1",
                ),
                id="mtr-sync-wf-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            outcome = await handle.result()
            assert not outcome.parent_wait_timed_out
            assert outcome.external_entity_id == "SAP-MTR-M-WF-1"
            assert erp.synced_calls[-1] == ("METER_ASSET", "M-WF-1", None)

            history = await handle.fetch_history()
            replay_res = await replay_workflow_history_json(
                workflows=(MeterAssetSyncWorkflow,),
                workflow_id="mtr-sync-wf-1",
                history_json=history.to_json(),
                passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
            )
            assert replay_res.is_ok
