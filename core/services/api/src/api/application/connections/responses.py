"""Shared read and response DTOs for Self-Service Connections use cases."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from api.ports import ConnectionHealthDto
from connections import (
    ConnectionEntityConfig,
    ConnectionSpec,
    ConnectionTestStatus,
    DiscoveredEntitySchema,
    SyncRun,
)


@dataclass(frozen=True)
class ActiveConnectionSummaryDto:
    """Active connection card summary merging persisted spec, entity counts, and live health."""

    connection: ConnectionSpec
    entity_count: int
    enabled_entity_count: int
    total_records_synced: int
    last_synced_at_utc: datetime | None
    health: ConnectionHealthDto | None = None


@dataclass(frozen=True)
class ConnectionDetailDto:
    """Complete detail payload for the Connection Detail workspace."""

    connection: ConnectionSpec
    entities: tuple[ConnectionEntityConfig, ...]
    recent_runs: tuple[SyncRun, ...]
    health: ConnectionHealthDto | None = None


@dataclass(frozen=True)
class ConnectionTestResultDto:
    """Result of an on-demand live endpoint reachability test."""

    connection: ConnectionSpec
    status: ConnectionTestStatus
    detail: str
    tested_at_utc: datetime


@dataclass(frozen=True)
class DiscoveredEntitySelectionDto:
    """Discovered entity annotated with whether it is already configured on the connection."""

    schema: DiscoveredEntitySchema
    already_selected: bool


@dataclass(frozen=True)
class StopEntitySyncResultDto:
    """Result returned after canceling active runs and optionally clearing a schedule."""

    entity: ConnectionEntityConfig
    canceled_run_ids: tuple[str, ...]
    schedule_cleared: bool
