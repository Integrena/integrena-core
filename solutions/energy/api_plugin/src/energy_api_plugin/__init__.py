"""Container-isolated Energy vertical API plugin (manifests, routers, OpsStore, replay, correlation)."""

from energy_api_plugin.adapters import (
    DEFAULT_PROGRESS_QUERY_NAME,
    MAX_UNCOMPRESSED_QUARANTINE_BYTES,
    BronzeReplayProcessor,
    EnergyTemporalOpsAdapter,
    ParquetQuarantineQueryAdapter,
    ParquetSilverQueryAdapter,
    QuarantineReplayProcessor,
    ReplayKind,
    SilverEgressReplayProcessor,
    SourceRefetchReplayProcessor,
    SqlAlchemyEnergyOpsStore,
    build_energy_stage_processors,
    remediation_hint_for_quarantine_code,
)
from energy_api_plugin.catalog import (
    ENERGY_CONNECTION_SYNC_WORKFLOW_NAME,
    ENERGY_REPLAY_WORKFLOW_NAME,
    ENERGY_WEBHOOK_COMMAND_WORKFLOWS,
    ENERGY_WORKFLOW_CATALOG,
    default_energy_pipeline_specs,
)
from energy_api_plugin.command_correlation import EnergyCommandCorrelationResolver
from energy_api_plugin.delivery_resolver import EnergyDeliveryWorkflowIdResolver
from energy_api_plugin.manifests import ENERGY_CONNECTOR_CATALOG
from energy_api_plugin.ops_matchers import (
    OUTAGE_WORKFLOW_TOKEN,
    delivery_contains_device_command,
    delivery_contains_meter_event,
    extract_workflow_batch_records,
)
from energy_api_plugin.pipeline_metrics import EnergyPipelineMetricsProvider
from energy_api_plugin.plugin import (
    ENERGY_ALLOWED_CONNECTION_CATEGORIES,
    ENERGY_API_TITLE,
    ENERGY_NON_PII_DELIVERY_SOURCE_REF_TYPES,
    ENERGY_PLUGIN_NAME,
    ENERGY_SUPPORTED_CANONICAL_ENTITY_TYPES,
    EnergyApiPlugin,
    build_energy_api_plugin,
)
from energy_api_plugin.ports import (
    DataExplorerEntityKey,
    EnergyOpsStorePort,
    EnergyTemporalOpsPort,
    LineageDbSnapshot,
    LiveExtractionProgressDto,
    QuarantinePageResultDto,
    QuarantineQueryPort,
    QuarantineRowDto,
    RecordDetailSnapshot,
)
from energy_api_plugin.routers import ENERGY_ROUTERS
from energy_api_plugin.state import ENERGY_STATE_KEY, EnergyApiState
from energy_api_plugin.workflow_enricher import EnergyWorkflowPipelineEnricher
from energy_api_plugin.workflow_presentation import EnergyWorkflowRunPresentationResolver

__all__ = [
    "DEFAULT_PROGRESS_QUERY_NAME",
    "ENERGY_ALLOWED_CONNECTION_CATEGORIES",
    "ENERGY_API_TITLE",
    "ENERGY_CONNECTION_SYNC_WORKFLOW_NAME",
    "ENERGY_CONNECTOR_CATALOG",
    "ENERGY_NON_PII_DELIVERY_SOURCE_REF_TYPES",
    "ENERGY_PLUGIN_NAME",
    "ENERGY_REPLAY_WORKFLOW_NAME",
    "ENERGY_ROUTERS",
    "ENERGY_STATE_KEY",
    "ENERGY_SUPPORTED_CANONICAL_ENTITY_TYPES",
    "ENERGY_WEBHOOK_COMMAND_WORKFLOWS",
    "ENERGY_WORKFLOW_CATALOG",
    "MAX_UNCOMPRESSED_QUARANTINE_BYTES",
    "OUTAGE_WORKFLOW_TOKEN",
    "BronzeReplayProcessor",
    "DataExplorerEntityKey",
    "EnergyApiPlugin",
    "EnergyApiState",
    "EnergyCommandCorrelationResolver",
    "EnergyDeliveryWorkflowIdResolver",
    "EnergyOpsStorePort",
    "EnergyPipelineMetricsProvider",
    "EnergyTemporalOpsAdapter",
    "EnergyTemporalOpsPort",
    "EnergyWorkflowPipelineEnricher",
    "EnergyWorkflowRunPresentationResolver",
    "LineageDbSnapshot",
    "LiveExtractionProgressDto",
    "ParquetQuarantineQueryAdapter",
    "ParquetSilverQueryAdapter",
    "QuarantinePageResultDto",
    "QuarantineQueryPort",
    "QuarantineReplayProcessor",
    "QuarantineRowDto",
    "RecordDetailSnapshot",
    "ReplayKind",
    "SilverEgressReplayProcessor",
    "SourceRefetchReplayProcessor",
    "SqlAlchemyEnergyOpsStore",
    "build_energy_api_plugin",
    "build_energy_stage_processors",
    "default_energy_pipeline_specs",
    "delivery_contains_device_command",
    "delivery_contains_meter_event",
    "extract_workflow_batch_records",
    "remediation_hint_for_quarantine_code",
]
