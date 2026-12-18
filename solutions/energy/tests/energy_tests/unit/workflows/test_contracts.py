"""Unit tests for Energy Solution queues, topics, DTOs, and PipelineGraphSpec manifests."""

from __future__ import annotations

import pytest

from energy.workflows.contracts import (
    ConsolidatedDeliverRequestDto,
    DispatchSliceRequestDto,
    FinalizeExtractJobRequestDto,
    HesVendorExtractInput,
    OutageEscalationSweepInput,
    PlannedSliceDto,
    SliceDeliverRequestDto,
    UtilityTopic,
)
from energy.workflows.contracts.pipeline_graphs import (
    build_mdm_extract_pipeline_graph,
    build_meter_asset_sync_pipeline_graph,
    build_outage_telemetry_pipeline_graph,
    build_service_order_sync_pipeline_graph,
    build_work_order_sync_pipeline_graph,
)
from temporal import DEFAULT_EGRESS_RATE_LIMIT_RPS, WorkflowTaskQueue, egress_task_queue


@pytest.mark.unit
def test_egress_task_queue_resolves_connection_slugs() -> None:
    assert egress_task_queue("landis_gyr") == "egress.landis_gyr"
    assert egress_task_queue("custom_hes") == "egress.custom_hes"
    with pytest.raises(ValueError, match="connection_slug"):
        egress_task_queue("  ")


@pytest.mark.unit
def test_pipeline_graph_manifests_export_expected_ids() -> None:
    assert build_mdm_extract_pipeline_graph().pipeline_id == "energy.mdm_hes_extract"
    assert build_outage_telemetry_pipeline_graph().pipeline_id == "energy.outage_telemetry"
    assert build_service_order_sync_pipeline_graph().pipeline_id == "energy.service_order_sync"
    assert build_work_order_sync_pipeline_graph().pipeline_id == "energy.work_order_sync"
    assert build_meter_asset_sync_pipeline_graph().pipeline_id == "energy.meter_asset_sync"
    assert UtilityTopic.OUTAGES_REALTIME.value == "energy.outages.realtime"
    assert WorkflowTaskQueue.DEFAULT.value == "default"
    assert DEFAULT_EGRESS_RATE_LIMIT_RPS == 25.0


@pytest.mark.unit
def test_mdm_extract_claim_check_dtos_preserve_fields() -> None:
    slc = PlannedSliceDto(
        slice_id="s1",
        job_id="j1",
        hes_vendor="itron",
        hes_endpoint_key="it-1",
        slice_start_iso="2026-06-01T00:00:00+00:00",
        slice_end_iso="2026-06-02T00:00:00+00:00",
        meter_serials_uri="manifests/extractions/j1/itron/it-1.json",
        meter_count=5000,
    )
    req = DispatchSliceRequestDto("c1", slc)
    deliver = SliceDeliverRequestDto(
        "c1", "oracle_mdm", "s1", "b1", "silver/a.parquet", 1, "a" * 64, "itron"
    )
    fin = FinalizeExtractJobRequestDto("j1", "c1", 1, 1, 0, 0)
    assert req.slice.hes_vendor == "itron"
    assert req.slice.meter_count == 5000
    assert deliver.requested_by_system == "oracle_mdm"
    assert deliver.batch_id == "b1"
    assert fin.completed_slices == 1


@pytest.mark.unit
def test_outage_escalation_sweep_input_enforces_positive_bounds() -> None:
    valid = OutageEscalationSweepInput(
        escalation_threshold_seconds=300,
        batch_limit=100,
        max_chunks_per_run=5,
        lease_seconds=120,
    )
    assert valid.lease_seconds == 120
    with pytest.raises(ValueError, match="escalation_threshold_seconds"):
        OutageEscalationSweepInput(escalation_threshold_seconds=0)
    with pytest.raises(ValueError, match="batch_limit"):
        OutageEscalationSweepInput(batch_limit=0)
    with pytest.raises(ValueError, match="max_chunks_per_run"):
        OutageEscalationSweepInput(max_chunks_per_run=0)
    with pytest.raises(ValueError, match="lease_seconds"):
        OutageEscalationSweepInput(lease_seconds=0)


@pytest.mark.unit
def test_mdm_extract_delivery_dtos_reject_blank_requested_by_system() -> None:
    with pytest.raises(ValueError, match="requested_by_system"):
        HesVendorExtractInput(
            parent_workflow_id="wf-1",
            job_id="j1",
            correlation_id="c1",
            requested_by_system="   ",
            hes_vendor="itron",
            slices=[],
        )
    with pytest.raises(ValueError, match="requested_by_system"):
        SliceDeliverRequestDto("c1", "  ", "s1", "b1", "silver/a.parquet", 1, "a" * 64, "itron")
    with pytest.raises(ValueError, match="requested_by_system"):
        ConsolidatedDeliverRequestDto("c1", "", "j1", [])
