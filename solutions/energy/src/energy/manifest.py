"""Lightweight Energy ModuleManifest (lazy CallableRefs ONLY — zero api/workflow/polars imports)."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType

from energy.catalog import (
    ENERGY_CONNECTION_SYNC_WORKFLOW_NAME,
    ENERGY_REPLAY_WORKFLOW_NAME,
    ENERGY_WEBHOOK_COMMAND_WORKFLOWS,
    ENERGY_WORKFLOW_CATALOG,
    default_energy_pipeline_specs,
)
from energy.entities.models import (
    CanonicalSyncEntityType,
    ConnectionCategory,
    DeliverySourceRefType,
)
from energy.entities.policy_schemas import build_remote_disconnect_policy_descriptor
from energy.workflows.contracts import (
    DEFAULT_HES_RESPONSES_CONSUMER_GROUP,
    DEFAULT_OUTAGE_CONSUMER_GROUP,
    DEFAULT_REMOTE_DISCONNECT_CONSUMER_GROUP,
    HES_COMMAND_RESPONSES_TRIGGER_NAME,
    OUTAGE_TELEMETRY_TRIGGER_NAME,
    REMOTE_DISCONNECT_COMMANDS_TRIGGER_NAME,
    REMOTE_DISCONNECT_WORKFLOW_NAME,
    SIGNAL_HES_COMMAND_RESULT,
    UtilityTopic,
)
from runtime import CallableRef, EntityDefinition, ModuleManifest, StreamTriggerSpec
from temporal.contracts import StreamDispatchMode, WorkflowTaskQueue

ENERGY_MODULE_NAME = "energy"
ENERGY_API_TITLE = "Integrena Energy Operations Cockpit API"

ENERGY_PASSTHROUGH_MODULES: tuple[str, ...] = (
    "energy.entities.models",
    "energy.logic.rules",
    "energy.workflows.contracts",
)

ENERGY_ALLOWED_CONNECTION_CATEGORIES: frozenset[str] = frozenset(
    category.value for category in ConnectionCategory
)

ENERGY_NON_PII_DELIVERY_SOURCE_REF_TYPES: frozenset[str] = frozenset(
    {
        DeliverySourceRefType.BATCH.value,
        DeliverySourceRefType.EXTRACTION_SLICE.value,
        DeliverySourceRefType.METER_EVENT.value,
        DeliverySourceRefType.METER_EVENT_CLUSTER.value,
    }
)

ENERGY_ENTITIES: tuple[EntityDefinition, ...] = (
    EntityDefinition(
        entity_key="consumers",
        canonical_type=CanonicalSyncEntityType.CONSUMER.value,
        label="Consumers",
        table_name="consumers",
        pii_columns=frozenset({"full_name", "email", "phone"}),
    ),
    EntityDefinition(
        entity_key="premises",
        canonical_type=CanonicalSyncEntityType.PREMISE.value,
        label="Premises",
        table_name="premises",
        pii_columns=frozenset({"street_address", "postal_code"}),
    ),
    EntityDefinition(
        entity_key="service_points",
        canonical_type=CanonicalSyncEntityType.SERVICE_POINT.value,
        label="Service Points",
        table_name="service_points",
    ),
    EntityDefinition(
        entity_key="meter_assets",
        canonical_type=CanonicalSyncEntityType.METER_ASSET.value,
        label="Meter Assets",
        table_name="meter_assets",
    ),
    EntityDefinition(
        entity_key="meter_hes_bindings",
        canonical_type=CanonicalSyncEntityType.METER_HES_BINDING.value,
        label="Meter HES Bindings",
        table_name="meter_hes_bindings",
    ),
    EntityDefinition(
        entity_key="grid_topology",
        canonical_type=CanonicalSyncEntityType.GRID_TOPOLOGY.value,
        label="Grid Topology",
        table_name="grid_topology",
    ),
    EntityDefinition(
        entity_key="service_orders",
        canonical_type=CanonicalSyncEntityType.SERVICE_ORDER.value,
        label="Service Orders",
        table_name="service_orders",
    ),
    EntityDefinition(
        entity_key="work_orders",
        canonical_type=CanonicalSyncEntityType.WORK_ORDER.value,
        label="Work Orders",
        table_name="work_orders",
    ),
    EntityDefinition(
        entity_key="interval_readings",
        canonical_type=CanonicalSyncEntityType.INTERVAL_READINGS.value,
        label="Interval Readings",
        table_name=None,
    ),
)

ENERGY_SOURCE_ENTITY_MAPPINGS: Mapping[tuple[str, str], str] = MappingProxyType(
    {
        # SAP IS-U
        ("sap_isu", "BusinessPartner"): CanonicalSyncEntityType.CONSUMER.value,
        ("sap_isu", "Consumers"): CanonicalSyncEntityType.CONSUMER.value,
        ("sap_isu", "Premise"): CanonicalSyncEntityType.PREMISE.value,
        ("sap_isu", "Premises"): CanonicalSyncEntityType.PREMISE.value,
        ("sap_isu", "Installation"): CanonicalSyncEntityType.SERVICE_POINT.value,
        ("sap_isu", "ServicePoints"): CanonicalSyncEntityType.SERVICE_POINT.value,
        ("sap_isu", "Device"): CanonicalSyncEntityType.METER_ASSET.value,
        ("sap_isu", "MeterAssets"): CanonicalSyncEntityType.METER_ASSET.value,
        ("sap_isu", "ServiceOrder"): CanonicalSyncEntityType.SERVICE_ORDER.value,
        ("sap_isu", "ServiceOrders"): CanonicalSyncEntityType.SERVICE_ORDER.value,
        ("sap_isu", "WorkOrder"): CanonicalSyncEntityType.WORK_ORDER.value,
        ("sap_isu", "WorkOrders"): CanonicalSyncEntityType.WORK_ORDER.value,
        # Oracle CC&B
        ("oracle_ccb", "Accounts"): CanonicalSyncEntityType.CONSUMER.value,
        ("oracle_ccb", "Consumers"): CanonicalSyncEntityType.CONSUMER.value,
        ("oracle_ccb", "Premises"): CanonicalSyncEntityType.PREMISE.value,
        ("oracle_ccb", "ServicePoints"): CanonicalSyncEntityType.SERVICE_POINT.value,
        ("oracle_ccb", "MeterAssets"): CanonicalSyncEntityType.METER_ASSET.value,
        ("oracle_ccb", "ServiceOrders"): CanonicalSyncEntityType.SERVICE_ORDER.value,
        ("oracle_ccb", "WorkOrders"): CanonicalSyncEntityType.WORK_ORDER.value,
        # IBM Maximo & OMS
        ("ibm_maximo", "WorkOrders"): CanonicalSyncEntityType.WORK_ORDER.value,
        ("ibm_maximo", "ServiceOrders"): CanonicalSyncEntityType.SERVICE_ORDER.value,
        ("utility_oms", "WorkOrders"): CanonicalSyncEntityType.WORK_ORDER.value,
        ("utility_oms", "ServiceOrders"): CanonicalSyncEntityType.SERVICE_ORDER.value,
        # Esri GIS
        ("esri_gis", "NetworkTopology"): CanonicalSyncEntityType.GRID_TOPOLOGY.value,
        ("esri_gis", "GridTopology"): CanonicalSyncEntityType.GRID_TOPOLOGY.value,
        ("esri_gis", "Premises"): CanonicalSyncEntityType.PREMISE.value,
        # MDM
        ("oracle_mdm", "IntervalReadings"): CanonicalSyncEntityType.INTERVAL_READINGS.value,
        ("itron_ee", "IntervalReadings"): CanonicalSyncEntityType.INTERVAL_READINGS.value,
        # HES
        ("itron", "EndpointBindings"): CanonicalSyncEntityType.METER_HES_BINDING.value,
        ("itron", "MeterHesBindings"): CanonicalSyncEntityType.METER_HES_BINDING.value,
        ("itron", "IntervalReadings"): CanonicalSyncEntityType.INTERVAL_READINGS.value,
        ("landis_gyr", "EndpointBindings"): CanonicalSyncEntityType.METER_HES_BINDING.value,
        ("landis_gyr", "MeterHesBindings"): CanonicalSyncEntityType.METER_HES_BINDING.value,
        ("landis_gyr", "IntervalReadings"): CanonicalSyncEntityType.INTERVAL_READINGS.value,
        ("siemens", "EndpointBindings"): CanonicalSyncEntityType.METER_HES_BINDING.value,
        ("siemens", "MeterHesBindings"): CanonicalSyncEntityType.METER_HES_BINDING.value,
        ("siemens", "IntervalReadings"): CanonicalSyncEntityType.INTERVAL_READINGS.value,
        ("sensus", "EndpointBindings"): CanonicalSyncEntityType.METER_HES_BINDING.value,
        ("sensus", "MeterHesBindings"): CanonicalSyncEntityType.METER_HES_BINDING.value,
        ("sensus", "IntervalReadings"): CanonicalSyncEntityType.INTERVAL_READINGS.value,
        ("zonos", "EndpointBindings"): CanonicalSyncEntityType.METER_HES_BINDING.value,
        ("zonos", "MeterHesBindings"): CanonicalSyncEntityType.METER_HES_BINDING.value,
        ("zonos", "IntervalReadings"): CanonicalSyncEntityType.INTERVAL_READINGS.value,
    }
)

ENERGY_STREAM_TRIGGERS: tuple[StreamTriggerSpec, ...] = (
    StreamTriggerSpec(
        trigger_name=OUTAGE_TELEMETRY_TRIGGER_NAME,
        topic=UtilityTopic.OUTAGES_REALTIME.value,
        consumer_group=DEFAULT_OUTAGE_CONSUMER_GROUP,
        workflow_type_name="energy.OutageBatchWorkflow",
        task_queue=WorkflowTaskQueue.CRITICAL,
        dispatch_mode=StreamDispatchMode.EXECUTE_SYNC,
    ),
    StreamTriggerSpec(
        trigger_name=REMOTE_DISCONNECT_COMMANDS_TRIGGER_NAME,
        topic=UtilityTopic.COMMANDS_INBOUND.value,
        consumer_group=DEFAULT_REMOTE_DISCONNECT_CONSUMER_GROUP,
        workflow_type_name=REMOTE_DISCONNECT_WORKFLOW_NAME,
        task_queue=WorkflowTaskQueue.DEFAULT,
        dispatch_mode=StreamDispatchMode.START_ASYNC,
    ),
    StreamTriggerSpec(
        trigger_name=HES_COMMAND_RESPONSES_TRIGGER_NAME,
        topic=UtilityTopic.HES_COMMAND_RESPONSES.value,
        consumer_group=DEFAULT_HES_RESPONSES_CONSUMER_GROUP,
        workflow_type_name=REMOTE_DISCONNECT_WORKFLOW_NAME,
        task_queue=WorkflowTaskQueue.DEFAULT,
        dispatch_mode=StreamDispatchMode.SIGNAL_WORKFLOW,
        signal_name=SIGNAL_HES_COMMAND_RESULT,
        correlation_key_path="command_id",
        fallback_correlation_key_paths=("hes_command_id",),
    ),
)


def build_module() -> ModuleManifest:
    """PEP 621 entry-point factory for ``integrena.modules``."""
    return ModuleManifest(
        name=ENERGY_MODULE_NAME,
        display_title=ENERGY_API_TITLE,
        entities=ENERGY_ENTITIES,
        source_entity_mappings=ENERGY_SOURCE_ENTITY_MAPPINGS,
        allowed_connection_categories=ENERGY_ALLOWED_CONNECTION_CATEGORIES,
        non_pii_delivery_source_ref_types=ENERGY_NON_PII_DELIVERY_SOURCE_REF_TYPES,
        workflows=ENERGY_WORKFLOW_CATALOG,
        webhook_command_workflows=ENERGY_WEBHOOK_COMMAND_WORKFLOWS,
        passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        stream_triggers=ENERGY_STREAM_TRIGGERS,
        pipeline_specs=default_energy_pipeline_specs(),
        policy_type_descriptors=(build_remote_disconnect_policy_descriptor(),),
        egress_connection_categories=frozenset({ConnectionCategory.HES.value}),
        default_replay_workflow_name=ENERGY_REPLAY_WORKFLOW_NAME,
        default_connection_sync_workflow_name=ENERGY_CONNECTION_SYNC_WORKFLOW_NAME,
        api_module_factory=CallableRef("energy.api.module", "build_api_module"),
        worker_module_factory=CallableRef("energy.workflows.worker", "build_worker_module"),
        tables_loader=CallableRef("energy.entities.tables", "register_tables"),
        migrations_dir=Path(__file__).resolve().parent / "entities" / "migrations",
    )


__all__ = [
    "ENERGY_ALLOWED_CONNECTION_CATEGORIES",
    "ENERGY_API_TITLE",
    "ENERGY_ENTITIES",
    "ENERGY_MODULE_NAME",
    "ENERGY_NON_PII_DELIVERY_SOURCE_REF_TYPES",
    "ENERGY_PASSTHROUGH_MODULES",
    "ENERGY_SOURCE_ENTITY_MAPPINGS",
    "ENERGY_STREAM_TRIGGERS",
    "build_module",
]
