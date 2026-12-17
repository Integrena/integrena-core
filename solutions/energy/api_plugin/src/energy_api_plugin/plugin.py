"""Energy vertical ApiSolutionPlugin implementation (zero worker/pubsub/workflow deps)."""

from __future__ import annotations

from authz import CapabilityDescriptor, RoleDefinitionDTO
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectorCatalogItemDto,
    EntityDiscoveryCatalogPort,
    PipelineEdge,
    PipelineGraphSpec,
    PipelineStageNode,
)
from energy_api_plugin.discovery import EnergyDiscoveryCatalog
from energy_canonical import (
    CanonicalSyncEntityType,
    ConnectionCategory,
    DeliverySourceRefType,
)
from energy_store import build_remote_disconnect_policy_descriptor
from plugins.api import ApiSolutionPlugin
from policies import PolicyTypeDescriptor
from temporal.contracts import (
    WorkflowCatalogEntryDto,
    WorkflowCategory,
    WorkflowTaskQueue,
    WorkflowTriggerKind,
)

ENERGY_PLUGIN_NAME = "energy"
ENERGY_API_TITLE = "Integrena Energy Operations Cockpit API"
ENERGY_REPLAY_WORKFLOW_NAME = "energy.ReplayWorkflow"
ENERGY_CONNECTION_SYNC_WORKFLOW_NAME = "energy.ConnectionEntitySyncWorkflow"
ENERGY_ALLOWED_CONNECTION_CATEGORIES: frozenset[str] = frozenset(
    category.value for category in ConnectionCategory
)
ENERGY_SUPPORTED_CANONICAL_ENTITY_TYPES: frozenset[str] = frozenset(
    entity_type.value for entity_type in CanonicalSyncEntityType
)
ENERGY_NON_PII_DELIVERY_SOURCE_REF_TYPES: frozenset[str] = frozenset(
    {
        DeliverySourceRefType.BATCH.value,
        DeliverySourceRefType.EXTRACTION_SLICE.value,
        DeliverySourceRefType.METER_EVENT.value,
        DeliverySourceRefType.METER_EVENT_CLUSTER.value,
    }
)

ENERGY_CONNECTOR_CATALOG: tuple[ConnectorCatalogItemDto, ...] = (
    ConnectorCatalogItemDto(
        vendor="landis_gyr",
        name="Landis+Gyr Command Center HES",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        description="Smart-meter interval extracts, on-demand reads, and remote connect/disconnect.",
        default_auth_type=ConnectionAuthType.MTLS,
        sample_endpoint_url="https://landis-gyr.utility.internal/api",
    ),
    ConnectorCatalogItemDto(
        vendor="itron",
        name="Itron OpenWay Collection Engine",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.SOAP,
        description="MultiSpeak SOAP 1.1/1.2 collection engine for AMI intervals and outage pings.",
        default_auth_type=ConnectionAuthType.MTLS,
        sample_endpoint_url="https://itron-openway.utility.internal/soap",
    ),
    ConnectorCatalogItemDto(
        vendor="zonos",
        name="Zonos AMI Head-End System",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        description="High-throughput REST HES for urban AMI meter fleets and outage telemetry.",
        default_auth_type=ConnectionAuthType.OAUTH2_CC,
        sample_endpoint_url="https://zonos.utility.internal/api",
    ),
    ConnectorCatalogItemDto(
        vendor="siemens",
        name="Siemens EnergyIP HES",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        description="Enterprise smart-grid HES for commercial & industrial interval metering.",
        default_auth_type=ConnectionAuthType.OAUTH2_CC,
        sample_endpoint_url="https://energyip.utility.internal/api",
    ),
    ConnectorCatalogItemDto(
        vendor="sensus",
        name="Sensus FlexNet HES",
        category=ConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        description="Two-way RF AMI collection engine for electric, water, and gas endpoints.",
        default_auth_type=ConnectionAuthType.MTLS,
        sample_endpoint_url="https://flexnet.utility.internal/api",
    ),
    ConnectorCatalogItemDto(
        vendor="oracle_mdm",
        name="Oracle Utilities Meter Data Management",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.REST,
        description="Validated interval reading delivery and master meter directory.",
        default_auth_type=ConnectionAuthType.OAUTH2_CC,
        sample_endpoint_url="https://oracle-mdm.utility.internal/api",
    ),
    ConnectorCatalogItemDto(
        vendor="itron_ee",
        name="Itron Enterprise Edition (IEE) MDM",
        category=ConnectionCategory.MDM,
        protocol=ConnectionProtocol.SOAP,
        description="SOAP/XML meter data delivery and enterprise validation acknowledgments.",
        default_auth_type=ConnectionAuthType.MTLS,
        sample_endpoint_url="https://itron-ee.utility.internal/soap",
    ),
    ConnectorCatalogItemDto(
        vendor="sap_isu",
        name="SAP IS-U / S/4HANA Utilities ERP",
        category=ConnectionCategory.ERP,
        protocol=ConnectionProtocol.REST,
        description="Authoritative Meter Assets, Service Orders, and Work Orders master data sync.",
        default_auth_type=ConnectionAuthType.OAUTH2_CC,
        sample_endpoint_url="https://sap-isu.utility.internal/api",
    ),
    ConnectorCatalogItemDto(
        vendor="utility_oms",
        name="Utility Outage Management System (OMS)",
        category=ConnectionCategory.OMS,
        protocol=ConnectionProtocol.REST,
        description="Real-time feeder/transformer outage alerts and restoration dispatch.",
        default_auth_type=ConnectionAuthType.API_KEY,
        sample_endpoint_url="https://oms.utility.internal/api",
    ),
)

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
        display_name="MDM ↔ HES Interval Extraction",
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


class EnergyApiPlugin(ApiSolutionPlugin):
    """Energy & Utilities vertical solution plugin for the pure-HTTP Cockpit API."""

    @property
    def name(self) -> str:
        return ENERGY_PLUGIN_NAME

    def display_title(self) -> str | None:
        return ENERGY_API_TITLE

    def connector_catalog(self) -> tuple[ConnectorCatalogItemDto, ...]:
        return ENERGY_CONNECTOR_CATALOG

    def allowed_connection_categories(self) -> frozenset[str]:
        return ENERGY_ALLOWED_CONNECTION_CATEGORIES

    def supported_canonical_entity_types(self) -> frozenset[str]:
        return ENERGY_SUPPORTED_CANONICAL_ENTITY_TYPES

    def non_pii_delivery_source_ref_types(self) -> frozenset[str]:
        return ENERGY_NON_PII_DELIVERY_SOURCE_REF_TYPES

    def workflow_catalog(self) -> tuple[WorkflowCatalogEntryDto, ...]:
        return ENERGY_WORKFLOW_CATALOG

    def webhook_command_workflows(self) -> frozenset[str]:
        return ENERGY_WEBHOOK_COMMAND_WORKFLOWS

    def pipeline_specs(self) -> tuple[PipelineGraphSpec, ...]:
        return default_energy_pipeline_specs()

    def discovery_catalog(self) -> EntityDiscoveryCatalogPort | None:
        return EnergyDiscoveryCatalog()

    def policy_type_descriptors(self) -> tuple[PolicyTypeDescriptor, ...]:
        return (build_remote_disconnect_policy_descriptor(),)

    def capability_descriptors(self) -> tuple[CapabilityDescriptor, ...]:
        return ()

    def role_definitions(self) -> tuple[RoleDefinitionDTO, ...]:
        return ()

    def default_replay_workflow_name(self) -> str | None:
        return ENERGY_REPLAY_WORKFLOW_NAME

    def default_connection_sync_workflow_name(self) -> str | None:
        return ENERGY_CONNECTION_SYNC_WORKFLOW_NAME


def build_energy_api_plugin() -> EnergyApiPlugin:
    """PEP 621 entry-point factory for ``integrena.api_plugins``."""
    return EnergyApiPlugin()
