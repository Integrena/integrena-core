"""Declarative Energy workflow catalog and pipeline graph specifications (zero FastAPI/worker deps)."""

from __future__ import annotations

from connections import (
    PipelineEdge,
    PipelineGraphSpec,
    PipelineStageNode,
)
from temporal.contracts import (
    WorkflowCatalogEntryDto,
    WorkflowCategory,
    WorkflowTaskQueue,
    WorkflowTriggerKind,
)

ENERGY_REPLAY_WORKFLOW_NAME = "energy.ReplayWorkflow"
ENERGY_CONNECTION_SYNC_WORKFLOW_NAME = "energy.ConnectionEntitySyncWorkflow"

ENERGY_WORKFLOW_CATALOG: tuple[WorkflowCatalogEntryDto, ...] = (
    WorkflowCatalogEntryDto(
        workflow_type="energy.OutageBatchWorkflow",
        display_name="Real-Time Outage Processing",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.STREAM,
        task_queue=WorkflowTaskQueue.CRITICAL.value,
        description=(
            "Ingests HES outage telemetry micro-batches, enriches feeder/transformer topology, "
            "and delivers clustered alerts to OMS."
        ),
        contains_pii=False,
    ),
    WorkflowCatalogEntryDto(
        workflow_type="energy.OutageEscalationSweepWorkflow",
        display_name="Outage Escalation Sweep",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.SCHEDULED,
        task_queue=WorkflowTaskQueue.CRITICAL.value,
        description=(
            "Sweeps overdue open outages and escalates unresolved feeder or transformer incidents."
        ),
        contains_pii=False,
    ),
    WorkflowCatalogEntryDto(
        workflow_type="energy.MdmHesExtractWorkflow",
        display_name="MDM <-> HES Interval Extraction",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.MANUAL,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=(
            "Orchestrates multi-HES scatter-gather interval extraction jobs and delivers "
            "validated slices to MDM."
        ),
        contains_pii=False,
    ),
    WorkflowCatalogEntryDto(
        workflow_type="energy.HesVendorExtractChildWorkflow",
        display_name="HES Vendor Slice Extraction",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.EVENT,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=(
            "Child workflow extracting and validating a single HES vendor interval reading slice."
        ),
        contains_pii=False,
    ),
    WorkflowCatalogEntryDto(
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        display_name="Credit-Driven Remote Disconnection",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.WEBHOOK,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=(
            "Evaluates regulatory windows, Happy Hours, holidays, moratoriums, life-support safety, "
            "and live CIS billing before dispatching remote disconnects to HES."
        ),
        contains_pii=True,
    ),
    WorkflowCatalogEntryDto(
        workflow_type="energy.MeterAssetSyncWorkflow",
        display_name="Meter Asset Synchronization",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.EVENT,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=(
            "Synchronizes meter lifecycle records across ERP, HES, and the canonical registry."
        ),
        contains_pii=True,
    ),
    WorkflowCatalogEntryDto(
        workflow_type="energy.ServiceOrderSyncWorkflow",
        display_name="Service Order Orchestration",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.EVENT,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=(
            "Orchestrates connect/disconnect service orders from CIS/ERP to HES endpoints."
        ),
        contains_pii=True,
    ),
    WorkflowCatalogEntryDto(
        workflow_type="energy.WorkOrderSyncWorkflow",
        display_name="Work Order Orchestration",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.EVENT,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description="Synchronizes field maintenance work orders across EAM and OMS.",
        contains_pii=True,
    ),
    WorkflowCatalogEntryDto(
        workflow_type=ENERGY_CONNECTION_SYNC_WORKFLOW_NAME,
        display_name="Connection Entity Sync",
        category=WorkflowCategory.CONNECTION_SYNC,
        trigger_kind=WorkflowTriggerKind.SCHEDULED,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=(
            "Syncs canonical entities (Consumers, Premises, Meters, Topology, Orders) from "
            "configured utility connections."
        ),
        contains_pii=True,
    ),
    WorkflowCatalogEntryDto(
        workflow_type=ENERGY_REPLAY_WORKFLOW_NAME,
        display_name="Pipeline Stage Replay",
        category=WorkflowCategory.SYSTEM,
        trigger_kind=WorkflowTriggerKind.MANUAL,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description=(
            "Executes audited replay of failed deliveries, quarantined rows, or extraction slices."
        ),
        contains_pii=True,
    ),
)

ENERGY_WEBHOOK_COMMAND_WORKFLOWS: frozenset[str] = frozenset(
    {
        "energy.RemoteDisconnectBatchWorkflow",
    }
)


def default_energy_pipeline_specs() -> tuple[PipelineGraphSpec, ...]:
    """Return the canonical read-only Energy integration pipeline topologies."""
    return (
        PipelineGraphSpec(
            pipeline_id="ami_interval_ingest",
            name="AMI Interval Ingest & Pre-VEE",
            stages=(
                PipelineStageNode(stage_id="bronze", label="Bronze Raw Landing", kind="INGEST"),
                PipelineStageNode(
                    stage_id="pre_vee", label="Pre-VEE & OBIS Normalize", kind="TRANSFORM"
                ),
                PipelineStageNode(stage_id="silver", label="Silver Iceberg & Parquet", kind="SINK"),
                PipelineStageNode(
                    stage_id="egress", label="MDM / SAP Delivery Ledger", kind="EGRESS"
                ),
            ),
            edges=(
                PipelineEdge(source_stage_id="bronze", target_stage_id="pre_vee"),
                PipelineEdge(source_stage_id="pre_vee", target_stage_id="silver"),
                PipelineEdge(source_stage_id="silver", target_stage_id="egress"),
            ),
        ),
        PipelineGraphSpec(
            pipeline_id="mdm_scheduled_extraction",
            name="MDM Scheduled Multi-HES Extraction",
            stages=(
                PipelineStageNode(
                    stage_id="extract_cmd", label="MDM Extract Command", kind="TRIGGER"
                ),
                PipelineStageNode(
                    stage_id="hes_slices", label="Parallel HES Slices", kind="WORKFLOW"
                ),
                PipelineStageNode(
                    stage_id="mdm_deliver", label="MDM Two-Phase Delivery", kind="EGRESS"
                ),
            ),
            edges=(
                PipelineEdge(source_stage_id="extract_cmd", target_stage_id="hes_slices"),
                PipelineEdge(source_stage_id="hes_slices", target_stage_id="mdm_deliver"),
            ),
        ),
        PipelineGraphSpec(
            pipeline_id="outage_feeder_escalation",
            name="Outage Feeder Escalation",
            stages=(
                PipelineStageNode(
                    stage_id="last_gasp", label="HES Last-Gasp Events", kind="INGEST"
                ),
                PipelineStageNode(
                    stage_id="feeder_group", label="Feeder / Transformer Lease", kind="WORKFLOW"
                ),
                PipelineStageNode(
                    stage_id="oms_publish", label="OMS Outage Publication", kind="EGRESS"
                ),
            ),
            edges=(
                PipelineEdge(source_stage_id="last_gasp", target_stage_id="feeder_group"),
                PipelineEdge(source_stage_id="feeder_group", target_stage_id="oms_publish"),
            ),
        ),
    )
