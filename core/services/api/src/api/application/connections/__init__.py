"""Co-located CQRS use cases for Self-Service Connections, Discovery, and Sync."""

from api.application.connections._probes import (
    ConnectionProbeStrategy,
    ProbeOutcome,
    ProbeRuntimeContext,
    default_protocol_probe_strategies,
)
from api.application.connections.create_connection import (
    CreateConnectionCommand,
    CreateConnectionUseCase,
)
from api.application.connections.delete_connection import DeleteConnectionUseCase
from api.application.connections.discover_entities import DiscoverConnectionEntitiesUseCase
from api.application.connections.list_connections import (
    GetConnectionDetailUseCase,
    ListConnectionsUseCase,
    ListConnectorCatalogUseCase,
)
from api.application.connections.list_runs import (
    ListConnectionRunsQuery,
    ListConnectionRunsUseCase,
    ListEntityRunsQuery,
    ListEntityRunsUseCase,
)
from api.application.connections.remove_entity import (
    RemoveConnectionEntityCommand,
    RemoveConnectionEntityUseCase,
)
from api.application.connections.reset_checkpoint import (
    ResetEntityCheckpointCommand,
    ResetEntityCheckpointUseCase,
)
from api.application.connections.responses import (
    ActiveConnectionSummaryDto,
    ConnectionDetailDto,
    ConnectionTestResultDto,
    DiscoveredEntitySelectionDto,
    StopEntitySyncResultDto,
)
from api.application.connections.save_entities import (
    SaveConnectionEntitiesCommand,
    SaveConnectionEntitiesUseCase,
    UpsertConnectionEntityInput,
)
from api.application.connections.stop_sync import (
    EntityStopScope,
    StopEntitySyncCommand,
    StopEntitySyncUseCase,
)
from api.application.connections.test_connection import TestConnectionUseCase
from api.application.connections.trigger_sync import (
    TriggerEntitySyncCommand,
    TriggerEntitySyncUseCase,
)
from api.application.connections.update_connection import (
    UpdateConnectionCommand,
    UpdateConnectionUseCase,
)

__all__ = [
    "ActiveConnectionSummaryDto",
    "ConnectionDetailDto",
    "ConnectionProbeStrategy",
    "ConnectionTestResultDto",
    "CreateConnectionCommand",
    "CreateConnectionUseCase",
    "DeleteConnectionUseCase",
    "DiscoverConnectionEntitiesUseCase",
    "DiscoveredEntitySelectionDto",
    "EntityStopScope",
    "GetConnectionDetailUseCase",
    "ListConnectionRunsQuery",
    "ListConnectionRunsUseCase",
    "ListConnectionsUseCase",
    "ListConnectorCatalogUseCase",
    "ListEntityRunsQuery",
    "ListEntityRunsUseCase",
    "ProbeOutcome",
    "ProbeRuntimeContext",
    "RemoveConnectionEntityCommand",
    "RemoveConnectionEntityUseCase",
    "ResetEntityCheckpointCommand",
    "ResetEntityCheckpointUseCase",
    "SaveConnectionEntitiesCommand",
    "SaveConnectionEntitiesUseCase",
    "StopEntitySyncCommand",
    "StopEntitySyncResultDto",
    "StopEntitySyncUseCase",
    "TestConnectionUseCase",
    "TriggerEntitySyncCommand",
    "TriggerEntitySyncUseCase",
    "UpdateConnectionCommand",
    "UpdateConnectionUseCase",
    "UpsertConnectionEntityInput",
    "default_protocol_probe_strategies",
]
