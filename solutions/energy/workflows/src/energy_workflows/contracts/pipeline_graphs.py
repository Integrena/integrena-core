"""Static PipelineGraphSpec manifests surfaced in the Energy Operations Cockpit UI."""

from __future__ import annotations

from connections.domain import (
    PipelineEdge,
    PipelineGraphSpec,
    PipelineStageNode,
)


def build_mdm_extract_pipeline_graph() -> PipelineGraphSpec:
    return PipelineGraphSpec(
        pipeline_id="energy.mdm_hes_extract",
        name="MDM Multi-HES Historical Interval Extract",
        stages=(
            PipelineStageNode("mdm_request", "MDM Extract Request", "INGRESS"),
            PipelineStageNode("slice_planner", "SCD-2 HES Slice Planner", "ORCHESTRATOR"),
            PipelineStageNode("hes_dispatch", "Per-HES Rate-Limited Dispatch", "EGRESS"),
            PipelineStageNode("bronze_capture", "Bronze WORM Capture", "BRONZE"),
            PipelineStageNode("ami_prevee", "Polars Pre-VEE & Quarantine", "TRANSFORM"),
            PipelineStageNode("mdm_deliver", "MDM Silver / Claim-Check Egress", "EGRESS"),
        ),
        edges=(
            PipelineEdge("mdm_request", "slice_planner"),
            PipelineEdge("slice_planner", "hes_dispatch"),
            PipelineEdge("hes_dispatch", "bronze_capture"),
            PipelineEdge("bronze_capture", "ami_prevee"),
            PipelineEdge("ami_prevee", "mdm_deliver"),
        ),
    )


def build_outage_telemetry_pipeline_graph() -> PipelineGraphSpec:
    return PipelineGraphSpec(
        pipeline_id="energy.outage_telemetry",
        name="Burst-Safe AMI Outage Telemetry",
        stages=(
            PipelineStageNode("outage_bus", "EventBus (energy.outages.realtime)", "INGRESS"),
            PipelineStageNode("outage_batch", "Micro-Batch Upsert & Topology Enrich", "TRANSFORM"),
            PipelineStageNode("oms_alert", "OMS Immediate Alert Publisher", "EGRESS"),
            PipelineStageNode("feeder_sweep", "Temporal Feeder Escalation Sweep", "ORCHESTRATOR"),
        ),
        edges=(
            PipelineEdge("outage_bus", "outage_batch"),
            PipelineEdge("outage_batch", "oms_alert"),
            PipelineEdge("outage_batch", "feeder_sweep"),
        ),
    )


def build_service_order_sync_pipeline_graph() -> PipelineGraphSpec:
    return PipelineGraphSpec(
        pipeline_id="energy.service_order_sync",
        name="CIS ServiceOrder -> ERP/SAP IS-U Sync",
        stages=(
            PipelineStageNode("raw_audit", "Inbound CIS Raw Audit", "BRONZE"),
            PipelineStageNode("gem_check", "ServicePoint GEM Crosswalk Check", "TRANSFORM"),
            PipelineStageNode("delivery_ledger", "Two-Phase Delivery Ledger", "ORCHESTRATOR"),
            PipelineStageNode("erp_target", "SAP IS-U ServiceOrder Sync", "EGRESS"),
        ),
        edges=(
            PipelineEdge("raw_audit", "gem_check"),
            PipelineEdge("gem_check", "delivery_ledger"),
            PipelineEdge("delivery_ledger", "erp_target"),
        ),
    )


def build_work_order_sync_pipeline_graph() -> PipelineGraphSpec:
    return PipelineGraphSpec(
        pipeline_id="energy.work_order_sync",
        name="Field Service WorkOrder -> ERP/Maximo Sync",
        stages=(
            PipelineStageNode("raw_audit", "Inbound FSM Raw Audit", "BRONZE"),
            PipelineStageNode("gem_check", "ServicePoint GEM Crosswalk Check", "TRANSFORM"),
            PipelineStageNode("delivery_ledger", "Two-Phase Delivery Ledger", "ORCHESTRATOR"),
            PipelineStageNode("erp_target", "SAP PM / Maximo WorkOrder Sync", "EGRESS"),
        ),
        edges=(
            PipelineEdge("raw_audit", "gem_check"),
            PipelineEdge("gem_check", "delivery_ledger"),
            PipelineEdge("delivery_ledger", "erp_target"),
        ),
    )


def build_meter_asset_sync_pipeline_graph() -> PipelineGraphSpec:
    return PipelineGraphSpec(
        pipeline_id="energy.meter_asset_sync",
        name="SCD-2 MeterAsset -> ERP/CIS Master Sync",
        stages=(
            PipelineStageNode("raw_audit", "Inbound MeterAsset Audit", "BRONZE"),
            PipelineStageNode("gem_check", "ServicePoint GEM Crosswalk Check", "TRANSFORM"),
            PipelineStageNode("delivery_ledger", "Two-Phase Delivery Ledger", "ORCHESTRATOR"),
            PipelineStageNode("erp_target", "SAP IS-U Device Master Sync", "EGRESS"),
        ),
        edges=(
            PipelineEdge("raw_audit", "gem_check"),
            PipelineEdge("gem_check", "delivery_ledger"),
            PipelineEdge("delivery_ledger", "erp_target"),
        ),
    )
