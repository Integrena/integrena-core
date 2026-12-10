"""Self-Service Connections, Entity Discovery, Master Data Sync, and mTLS Health HTTP routes."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request, Response
from pydantic import BaseModel, Field

from api.application import (
    CreateConnectionCommand,
    CreateConnectionUseCase,
    DeleteConnectionUseCase,
    DiscoverConnectionEntitiesUseCase,
    GetConnectionDetailUseCase,
    GetConnectionsHealthUseCase,
    ListConnectionRunsQuery,
    ListConnectionRunsUseCase,
    ListConnectionsUseCase,
    ListConnectorCatalogUseCase,
    ResetEntityCheckpointCommand,
    ResetEntityCheckpointUseCase,
    SaveConnectionEntitiesCommand,
    SaveConnectionEntitiesUseCase,
    TestConnectionUseCase,
    TriggerEntitySyncCommand,
    TriggerEntitySyncUseCase,
    UpdateConnectionCommand,
    UpdateConnectionUseCase,
    UpsertConnectionEntityInput,
)
from api.auth import RequireCapability, get_api_runtime
from api.ports import AuthenticatedOperator, ConnectionHealthDto
from api.routers.errors import raise_http_for_domain_error
from authz import UtilityCapability
from canonical import (
    CanonicalSyncEntityType,
    ConnectionAuthType,
    ConnectionCategory,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionStatus,
    SyncMode,
    SyncRun,
)
from seedwork import JsonDict

router = APIRouter(prefix="/api/v1/connections", tags=["connections"])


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
    schedule_interval: str | None = None
    temporal_schedule_id: str | None = None
    webhook_secret_ref: str | None = None
    webhook_url: str
    entity_schema: JsonDict
    checkpoint_cursor: str | None = None
    total_records_synced: int
    last_synced_at_utc: datetime | None = None
    updated_at_utc: datetime


class SyncRunResponse(BaseModel):
    id: str
    connection_entity_id: str
    trigger_type: str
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
    category: ConnectionCategory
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
    canonical_entity_type: str
    primary_key: str
    description: str
    fields: list[DiscoveredFieldResponse]
    already_selected: bool


class DiscoverEntitiesResponse(BaseModel):
    connection_id: str
    items: list[DiscoveredEntityResponse]


class EntityConfigInputRequest(BaseModel):
    source_entity_name: str
    canonical_entity_type: CanonicalSyncEntityType
    is_enabled: bool = True
    sync_mode: SyncMode = SyncMode.MANUAL
    schedule_interval: str | None = None
    webhook_secret_ref: str | None = None
    entity_schema: JsonDict | None = None


class SaveConnectionEntitiesRequest(BaseModel):
    entities: list[EntityConfigInputRequest]


class ConnectionEntitiesResponse(BaseModel):
    items: list[ConnectionEntityResponse]


class ResetCheckpointRequest(BaseModel):
    reason: str


class SyncRunsListResponse(BaseModel):
    items: list[SyncRunResponse]


def _health_to_response(c: ConnectionHealthDto) -> ConnectionHealthItemResponse:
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


def _spec_to_response(spec: ConnectionSpec) -> ConnectionSpecResponse:
    return ConnectionSpecResponse(
        id=spec.id,
        slug=spec.slug,
        name=spec.name,
        category=spec.category.value,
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


def _entity_to_response(entity: ConnectionEntityConfig) -> ConnectionEntityResponse:
    return ConnectionEntityResponse(
        id=entity.id,
        connection_id=entity.connection_id,
        source_entity_name=entity.source_entity_name,
        canonical_entity_type=entity.canonical_entity_type.value,
        is_enabled=entity.is_enabled,
        sync_mode=entity.sync_mode.value,
        schedule_interval=entity.schedule_interval,
        temporal_schedule_id=entity.temporal_schedule_id,
        webhook_secret_ref=entity.webhook_secret_ref,
        webhook_url=f"/api/v1/webhooks/connections/{entity.connection_id}/{entity.id}",
        entity_schema=dict(entity.schema_json),
        checkpoint_cursor=entity.checkpoint_cursor,
        total_records_synced=entity.total_records_synced,
        last_synced_at_utc=entity.last_synced_at_utc,
        updated_at_utc=entity.updated_at_utc,
    )


def _run_to_response(run: SyncRun) -> SyncRunResponse:
    return SyncRunResponse(
        id=run.id,
        connection_entity_id=run.connection_entity_id,
        trigger_type=run.trigger_type.value,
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


@router.get("/health", response_model=ConnectionsHealthResponse)
async def get_connections_health(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_VIEWER, resource_type="connection")),
    ],
) -> ConnectionsHealthResponse:
    runtime = get_api_runtime(request)
    res = await GetConnectionsHealthUseCase(connection_health=runtime.connection_health).execute()
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return ConnectionsHealthResponse(items=[_health_to_response(c) for c in res.unwrap()])


@router.get("/catalog", response_model=ConnectorCatalogResponse)
async def list_connector_catalog(
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_VIEWER, resource_type="connection")),
    ],
) -> ConnectorCatalogResponse:
    items = ListConnectorCatalogUseCase().execute()
    return ConnectorCatalogResponse(
        items=[
            ConnectorCatalogItemResponse(
                vendor=item.vendor,
                name=item.name,
                category=item.category.value,
                protocol=item.protocol.value,
                description=item.description,
                default_auth_type=item.default_auth_type.value,
                supports_discovery=item.supports_discovery,
                supports_webhooks=item.supports_webhooks,
                sample_endpoint_url=item.sample_endpoint_url,
            )
            for item in items
        ]
    )


@router.get("", response_model=ConnectionListResponse)
async def list_connections(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_VIEWER, resource_type="connection")),
    ],
) -> ConnectionListResponse:
    runtime = get_api_runtime(request)
    res = await ListConnectionsUseCase(
        connection_repo=runtime.connection_repo,
        connection_health=runtime.connection_health,
    ).execute()
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return ConnectionListResponse(
        items=[
            ActiveConnectionCardResponse(
                connection=_spec_to_response(item.connection),
                entity_count=item.entity_count,
                enabled_entity_count=item.enabled_entity_count,
                total_records_synced=item.total_records_synced,
                last_synced_at_utc=item.last_synced_at_utc,
                health=_health_to_response(item.health) if item.health is not None else None,
            )
            for item in res.unwrap()
        ]
    )


@router.post("", response_model=ConnectionSpecResponse, status_code=201)
async def create_connection(
    request: Request,
    body: CreateConnectionRequest,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_OPERATOR, resource_type="connection")),
    ],
) -> ConnectionSpecResponse:
    runtime = get_api_runtime(request)
    res = await CreateConnectionUseCase(
        connection_repo=runtime.connection_repo,
        ops_store=runtime.ops_store,
        allow_http_endpoints=runtime.allow_http_endpoints,
        allowed_cert_root=runtime.allowed_cert_root,
    ).execute(
        CreateConnectionCommand(
            slug=body.slug,
            name=body.name,
            category=body.category,
            vendor=body.vendor,
            protocol=body.protocol,
            endpoint_url=body.endpoint_url,
            auth_type=body.auth_type,
            secret_ref=body.secret_ref,
            mtls_cert_path=body.mtls_cert_path,
            public_config_json=body.public_config_json,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _spec_to_response(res.unwrap())


@router.get("/{connection_id}", response_model=ConnectionDetailResponse)
async def get_connection_detail(
    request: Request,
    connection_id: str,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_VIEWER, resource_type="connection")),
    ],
) -> ConnectionDetailResponse:
    runtime = get_api_runtime(request)
    res = await GetConnectionDetailUseCase(
        connection_repo=runtime.connection_repo,
        sync_run_repo=runtime.sync_run_repo,
        connection_health=runtime.connection_health,
    ).execute(connection_id)
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    return ConnectionDetailResponse(
        connection=_spec_to_response(dto.connection),
        entities=[_entity_to_response(e) for e in dto.entities],
        recent_runs=[_run_to_response(r) for r in dto.recent_runs],
        health=_health_to_response(dto.health) if dto.health is not None else None,
    )


@router.patch("/{connection_id}", response_model=ConnectionSpecResponse)
async def update_connection(
    request: Request,
    connection_id: str,
    body: UpdateConnectionRequest,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_OPERATOR, resource_type="connection")),
    ],
) -> ConnectionSpecResponse:
    runtime = get_api_runtime(request)
    res = await UpdateConnectionUseCase(
        connection_repo=runtime.connection_repo,
        ops_store=runtime.ops_store,
        oauth2_token_store=runtime.oauth2_token_store,
        allow_http_endpoints=runtime.allow_http_endpoints,
        allowed_cert_root=runtime.allowed_cert_root,
    ).execute(
        UpdateConnectionCommand(
            connection_id=connection_id,
            name=body.name,
            endpoint_url=body.endpoint_url,
            auth_type=body.auth_type,
            secret_ref=body.secret_ref,
            mtls_cert_path=body.mtls_cert_path,
            status=body.status,
            public_config_json=body.public_config_json,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _spec_to_response(res.unwrap())


@router.delete("/{connection_id}", status_code=204)
async def delete_connection(
    request: Request,
    connection_id: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_REPLAY_ADMIN, resource_type="connection")),
    ],
) -> Response:
    runtime = get_api_runtime(request)
    res = await DeleteConnectionUseCase(
        connection_repo=runtime.connection_repo,
        sync_orchestrator=runtime.sync_orchestrator,
        ops_store=runtime.ops_store,
    ).execute(connection_id, operator=operator)
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return Response(status_code=204)


@router.post("/{connection_id}/test", response_model=ConnectionTestResponse)
async def test_connection(
    request: Request,
    connection_id: str,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_OPERATOR, resource_type="connection")),
    ],
) -> ConnectionTestResponse:
    runtime = get_api_runtime(request)
    res = await TestConnectionUseCase(
        connection_repo=runtime.connection_repo,
        discovery_connector=runtime.discovery_connector,
        secret_provider=runtime.secret_provider,
        oauth2_token_manager=runtime.oauth2_token_manager,
    ).execute(connection_id)
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    return ConnectionTestResponse(
        connection=_spec_to_response(dto.connection),
        status=dto.status.value,
        detail=dto.detail,
        tested_at_utc=dto.tested_at_utc,
    )


@router.post("/{connection_id}/discover", response_model=DiscoverEntitiesResponse)
async def discover_connection_entities(
    request: Request,
    connection_id: str,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_OPERATOR, resource_type="connection")),
    ],
) -> DiscoverEntitiesResponse:
    runtime = get_api_runtime(request)
    res = await DiscoverConnectionEntitiesUseCase(
        connection_repo=runtime.connection_repo,
        discovery_connector=runtime.discovery_connector,
        secret_provider=runtime.secret_provider,
        oauth2_token_manager=runtime.oauth2_token_manager,
    ).execute(connection_id)
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return DiscoverEntitiesResponse(
        connection_id=connection_id,
        items=[
            DiscoveredEntityResponse(
                name=item.schema.name,
                canonical_entity_type=item.schema.canonical_entity_type.value,
                primary_key=item.schema.primary_key,
                description=item.schema.description,
                fields=[
                    DiscoveredFieldResponse(
                        name=f.name,
                        field_type=f.field_type,
                        nullable=f.nullable,
                    )
                    for f in item.schema.fields
                ],
                already_selected=item.already_selected,
            )
            for item in res.unwrap()
        ],
    )


@router.put("/{connection_id}/entities", response_model=ConnectionEntitiesResponse)
async def save_connection_entities(
    request: Request,
    connection_id: str,
    body: SaveConnectionEntitiesRequest,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_OPERATOR, resource_type="connection")),
    ],
) -> ConnectionEntitiesResponse:
    runtime = get_api_runtime(request)
    res = await SaveConnectionEntitiesUseCase(
        connection_repo=runtime.connection_repo,
        sync_orchestrator=runtime.sync_orchestrator,
        ops_store=runtime.ops_store,
    ).execute(
        SaveConnectionEntitiesCommand(
            connection_id=connection_id,
            entities=tuple(
                UpsertConnectionEntityInput(
                    source_entity_name=e.source_entity_name,
                    canonical_entity_type=e.canonical_entity_type,
                    is_enabled=e.is_enabled,
                    sync_mode=e.sync_mode,
                    schedule_interval=e.schedule_interval,
                    webhook_secret_ref=e.webhook_secret_ref,
                    schema_json=e.entity_schema,
                )
                for e in body.entities
            ),
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return ConnectionEntitiesResponse(items=[_entity_to_response(e) for e in res.unwrap()])


@router.post(
    "/{connection_id}/entities/{entity_id}/sync",
    response_model=SyncRunResponse,
    status_code=202,
)
async def trigger_entity_sync(
    request: Request,
    connection_id: str,
    entity_id: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_OPERATOR, resource_type="connection")),
    ],
) -> SyncRunResponse:
    runtime = get_api_runtime(request)
    res = await TriggerEntitySyncUseCase(
        connection_repo=runtime.connection_repo,
        sync_run_repo=runtime.sync_run_repo,
        sync_orchestrator=runtime.sync_orchestrator,
        ops_store=runtime.ops_store,
    ).execute(
        TriggerEntitySyncCommand(connection_id=connection_id, entity_id=entity_id),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _run_to_response(res.unwrap())


@router.post(
    "/{connection_id}/entities/{entity_id}/reset-checkpoint",
    response_model=ConnectionEntityResponse,
)
async def reset_entity_checkpoint(
    request: Request,
    connection_id: str,
    entity_id: str,
    body: ResetCheckpointRequest,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_REPLAY_ADMIN, resource_type="connection")),
    ],
) -> ConnectionEntityResponse:
    runtime = get_api_runtime(request)
    res = await ResetEntityCheckpointUseCase(
        connection_repo=runtime.connection_repo,
        ops_store=runtime.ops_store,
    ).execute(
        ResetEntityCheckpointCommand(
            connection_id=connection_id,
            entity_id=entity_id,
            reason=body.reason,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return _entity_to_response(res.unwrap())


@router.get("/{connection_id}/runs", response_model=SyncRunsListResponse)
async def list_connection_runs(
    request: Request,
    connection_id: str,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_VIEWER, resource_type="connection")),
    ],
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> SyncRunsListResponse:
    runtime = get_api_runtime(request)
    res = await ListConnectionRunsUseCase(
        connection_repo=runtime.connection_repo,
        sync_run_repo=runtime.sync_run_repo,
    ).execute(ListConnectionRunsQuery(connection_id=connection_id, limit=limit, offset=offset))
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return SyncRunsListResponse(items=[_run_to_response(r) for r in res.unwrap()])
