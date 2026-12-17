"""Pydantic wire models and explicit DTO mappers for Connections HTTP routes."""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field

from api.ports import ConnectionHealthDto
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionStatus,
    SyncFromWindow,
    SyncMode,
    SyncRun,
    SyncStrategy,
)
from seedwork import JsonDict


class ConnectionHealthItemResponse(BaseModel):
    connection_id: str
    name: str
    vendor: str
    protocol: str
    endpoint_url: str
    reachable: bool
    circuit_state: str
    cert_status: str
    cert_expires_at_utc: datetime | None = None
    cert_days_remaining: int | None = None
    cert_subject: str | None = None
    detail: str | None = None


class ConnectionsHealthResponse(BaseModel):
    items: list[ConnectionHealthItemResponse]


class ConnectorCatalogItemResponse(BaseModel):
    vendor: str
    name: str
    category: str
    protocol: str
    description: str
    default_auth_type: str
    supports_discovery: bool
    supports_webhooks: bool
    sample_endpoint_url: str


class ConnectorCatalogResponse(BaseModel):
    items: list[ConnectorCatalogItemResponse]


class ConnectionSpecResponse(BaseModel):
    id: str
    slug: str
    name: str
    category: str
    vendor: str
    protocol: str
    endpoint_url: str
    auth_type: str
    secret_ref: str | None = None
    mtls_cert_path: str | None = None
    status: str
    public_config_json: JsonDict
    last_tested_at_utc: datetime | None = None
    last_test_status: str | None = None
    created_at_utc: datetime
    updated_at_utc: datetime


class ActiveConnectionCardResponse(BaseModel):
    connection: ConnectionSpecResponse
    entity_count: int
    enabled_entity_count: int
    total_records_synced: int
    last_synced_at_utc: datetime | None = None
    health: ConnectionHealthItemResponse | None = None


class ConnectionListResponse(BaseModel):
    items: list[ActiveConnectionCardResponse]


class ConnectionEntityResponse(BaseModel):
    id: str
    connection_id: str
    source_entity_name: str
    canonical_entity_type: str
    is_enabled: bool
    sync_mode: str
    sync_strategy: str
    sync_from: str
    sync_from_at_utc: datetime | None = None
    schedule_interval: str | None = None
    temporal_schedule_id: str | None = None
    entity_schema: JsonDict
    checkpoint_cursor: str | None = None
    total_records_synced: int
    last_synced_at_utc: datetime | None = None
    updated_at_utc: datetime


class SyncRunResponse(BaseModel):
    id: str
    connection_entity_id: str
    trigger_type: str
    sync_strategy: str
    status: str
    temporal_workflow_id: str | None = None
    correlation_id: str
    records_fetched: int
    records_synced: int
    records_failed: int
    error_detail: str | None = None
    started_at_utc: datetime
    completed_at_utc: datetime | None = None


class ConnectionDetailResponse(BaseModel):
    connection: ConnectionSpecResponse
    entities: list[ConnectionEntityResponse]
    recent_runs: list[SyncRunResponse]
    health: ConnectionHealthItemResponse | None = None


class CreateConnectionRequest(BaseModel):
    slug: str
    name: str
    category: str = Field(..., min_length=1, max_length=32)
    vendor: str
    protocol: ConnectionProtocol
    endpoint_url: str
    auth_type: ConnectionAuthType = ConnectionAuthType.NONE
    secret_ref: str | None = None
    mtls_cert_path: str | None = None
    public_config_json: JsonDict = Field(default_factory=dict)


class UpdateConnectionRequest(BaseModel):
    name: str | None = None
    endpoint_url: str | None = None
    auth_type: ConnectionAuthType | None = None
    secret_ref: str | None = None
    mtls_cert_path: str | None = None
    status: ConnectionStatus | None = None
    public_config_json: JsonDict | None = None


class ConnectionTestResponse(BaseModel):
    connection: ConnectionSpecResponse
    status: str
    detail: str
    tested_at_utc: datetime


class DiscoveredFieldResponse(BaseModel):
    name: str
    field_type: str
    nullable: bool


class DiscoveredEntityResponse(BaseModel):
    name: str
    canonical_entity_type: str | None = None
    primary_key: str
    description: str
    fields: list[DiscoveredFieldResponse]
    already_selected: bool


class DiscoverEntitiesResponse(BaseModel):
    connection_id: str
    items: list[DiscoveredEntityResponse]


class EntityConfigInputRequest(BaseModel):
    source_entity_name: str
    canonical_entity_type: str | None = None
    is_enabled: bool = True
    sync_mode: SyncMode = SyncMode.MANUAL
    sync_strategy: SyncStrategy | None = None
    sync_from: SyncFromWindow | None = None
    sync_from_at_utc: datetime | None = None
    schedule_interval: str | None = None
    entity_schema: JsonDict | None = None


class SaveConnectionEntitiesRequest(BaseModel):
    entities: list[EntityConfigInputRequest]


class ConnectionEntitiesResponse(BaseModel):
    items: list[ConnectionEntityResponse]


class TriggerSyncRequest(BaseModel):
    sync_strategy: SyncStrategy | None = None


class StopEntitySyncRequest(BaseModel):
    clear_schedule: bool = True


class StopEntitySyncResponse(BaseModel):
    entity: ConnectionEntityResponse
    canceled_run_ids: list[str]
    schedule_cleared: bool


class ResetCheckpointRequest(BaseModel):
    reason: str = Field(..., min_length=5, max_length=500)


class SyncRunsListResponse(BaseModel):
    items: list[SyncRunResponse]


def health_to_response(c: ConnectionHealthDto) -> ConnectionHealthItemResponse:
    """Map ConnectionHealthDto to its HTTP wire response model."""
    return ConnectionHealthItemResponse(
        connection_id=c.connection_id,
        name=c.name,
        vendor=c.vendor,
        protocol=c.protocol,
        endpoint_url=c.endpoint_url,
        reachable=c.reachable,
        circuit_state=c.circuit_state.value,
        cert_status=c.cert_status.value,
        cert_expires_at_utc=c.cert_expires_at_utc,
        cert_days_remaining=c.cert_days_remaining,
        cert_subject=c.cert_subject,
        detail=c.detail,
    )


def spec_to_response(spec: ConnectionSpec) -> ConnectionSpecResponse:
    """Map ConnectionSpec domain model to its HTTP wire response model."""
    return ConnectionSpecResponse(
        id=spec.id,
        slug=spec.slug,
        name=spec.name,
        category=spec.category,
        vendor=spec.vendor,
        protocol=spec.protocol.value,
        endpoint_url=spec.endpoint_url,
        auth_type=spec.auth_type.value,
        secret_ref=spec.secret_ref,
        mtls_cert_path=spec.mtls_cert_path,
        status=spec.status.value,
        public_config_json=dict(spec.public_config_json),
        last_tested_at_utc=spec.last_tested_at_utc,
        last_test_status=spec.last_test_status.value if spec.last_test_status else None,
        created_at_utc=spec.created_at_utc,
        updated_at_utc=spec.updated_at_utc,
    )


def entity_to_response(entity: ConnectionEntityConfig) -> ConnectionEntityResponse:
    """Map ConnectionEntityConfig domain model to its HTTP wire response model."""
    return ConnectionEntityResponse(
        id=entity.id,
        connection_id=entity.connection_id,
        source_entity_name=entity.source_entity_name,
        canonical_entity_type=entity.canonical_entity_type,
        is_enabled=entity.is_enabled,
        sync_mode=entity.sync_mode.value,
        sync_strategy=entity.sync_strategy.value,
        sync_from=entity.sync_from.value,
        sync_from_at_utc=entity.sync_from_at_utc,
        schedule_interval=entity.schedule_interval,
        temporal_schedule_id=entity.temporal_schedule_id,
        entity_schema=dict(entity.schema_json),
        checkpoint_cursor=entity.checkpoint_cursor,
        total_records_synced=entity.total_records_synced,
        last_synced_at_utc=entity.last_synced_at_utc,
        updated_at_utc=entity.updated_at_utc,
    )


def run_to_response(run: SyncRun) -> SyncRunResponse:
    """Map SyncRun domain model to its HTTP wire response model."""
    return SyncRunResponse(
        id=run.id,
        connection_entity_id=run.connection_entity_id,
        trigger_type=run.trigger_type.value,
        sync_strategy=run.sync_strategy.value,
        status=run.status.value,
        temporal_workflow_id=run.temporal_workflow_id,
        correlation_id=run.correlation_id,
        records_fetched=run.records_fetched,
        records_synced=run.records_synced,
        records_failed=run.records_failed,
        error_detail=run.error_detail,
        started_at_utc=run.started_at_utc,
        completed_at_utc=run.completed_at_utc,
    )
