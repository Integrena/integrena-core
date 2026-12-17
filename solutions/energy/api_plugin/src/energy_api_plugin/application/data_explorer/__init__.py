"""Canonical Data Explorer co-located CQRS use cases and EntityHandlerRegistry."""

from energy_api_plugin.application.data_explorer.dtos import (
    NON_PII_LINEAGE_PAYLOAD_ENTITIES,
    CanonicalEntitySpec,
    ColumnDataType,
    DataEntityRecordDetailDto,
    DataEntityRecordLineageDto,
    DataRecordFieldDto,
    DataRecordRowDto,
    EntityCatalogEntryDto,
    EntityColumnSpec,
    EntityStorageTier,
    OrphanQualityReportDto,
)
from energy_api_plugin.application.data_explorer.get_entity_record_detail import (
    GetConnectionEntityRecordDetailQuery,
    GetConnectionEntityRecordDetailUseCase,
    GetDataEntityRecordDetailQuery,
    GetDataEntityRecordDetailUseCase,
)
from energy_api_plugin.application.data_explorer.get_orphan_quality_report import (
    GetOrphanQualityReportUseCase,
)
from energy_api_plugin.application.data_explorer.handlers import (
    default_entity_handler_registry,
    resolve_connection_entity_target,
    resolve_entity_spec,
    resolve_entity_spec_for_canonical_type,
)
from energy_api_plugin.application.data_explorer.list_data_entities import ListDataEntitiesUseCase
from energy_api_plugin.application.data_explorer.list_entity_records import (
    ListConnectionEntityRecordsQuery,
    ListConnectionEntityRecordsUseCase,
    ListDataEntityRecordsQuery,
    ListDataEntityRecordsResultDto,
    ListDataEntityRecordsUseCase,
)
from energy_api_plugin.application.data_explorer.registry import (
    DataExplorerEntityHandler,
    EntityHandlerRegistry,
    EntityListContext,
    EntityListPage,
)

__all__ = [
    "NON_PII_LINEAGE_PAYLOAD_ENTITIES",
    "CanonicalEntitySpec",
    "ColumnDataType",
    "DataEntityRecordDetailDto",
    "DataEntityRecordLineageDto",
    "DataExplorerEntityHandler",
    "DataRecordFieldDto",
    "DataRecordRowDto",
    "EntityCatalogEntryDto",
    "EntityColumnSpec",
    "EntityHandlerRegistry",
    "EntityListContext",
    "EntityListPage",
    "EntityStorageTier",
    "GetConnectionEntityRecordDetailQuery",
    "GetConnectionEntityRecordDetailUseCase",
    "GetDataEntityRecordDetailQuery",
    "GetDataEntityRecordDetailUseCase",
    "GetOrphanQualityReportUseCase",
    "ListConnectionEntityRecordsQuery",
    "ListConnectionEntityRecordsUseCase",
    "ListDataEntitiesUseCase",
    "ListDataEntityRecordsQuery",
    "ListDataEntityRecordsResultDto",
    "ListDataEntityRecordsUseCase",
    "OrphanQualityReportDto",
    "default_entity_handler_registry",
    "resolve_connection_entity_target",
    "resolve_entity_spec",
    "resolve_entity_spec_for_canonical_type",
]
