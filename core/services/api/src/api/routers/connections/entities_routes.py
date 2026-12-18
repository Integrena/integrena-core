"""FastAPI routes for Connection entity discovery, subscription, sync control, and runs."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request, Response

from api.application import (
    DiscoverConnectionEntitiesUseCase,
    EntityStopScope,
    ListEntityRunsQuery,
    ListEntityRunsUseCase,
    RemoveConnectionEntityCommand,
    RemoveConnectionEntityUseCase,
    ResetEntityCheckpointCommand,
    ResetEntityCheckpointUseCase,
    SaveConnectionEntitiesCommand,
    SaveConnectionEntitiesUseCase,
    StopEntitySyncCommand,
    StopEntitySyncUseCase,
    TriggerEntitySyncCommand,
    TriggerEntitySyncUseCase,
    UpsertConnectionEntityInput,
)
from api.ports import AuthenticatedOperator, resolve_module_catalog
from api.routers.connections.schemas import (
    ConnectionEntitiesResponse,
    ConnectionEntityResponse,
    DiscoveredEntityResponse,
    DiscoveredFieldResponse,
    DiscoverEntitiesResponse,
    ResetCheckpointRequest,
    SaveConnectionEntitiesRequest,
    StopEntitySyncRequest,
    StopEntitySyncResponse,
    SyncRunResponse,
    SyncRunsListResponse,
    TriggerSyncRequest,
    entity_to_response,
    run_to_response,
)
from api.runtime import get_api_runtime
from authz import PlatformCapability
from http_api import RequireCapability, raise_http_for_domain_error

router = APIRouter(prefix="/api/v1/connections", tags=["connections"])


@router.post("/{connection_id}/discover", response_model=DiscoverEntitiesResponse)
async def discover_connection_entities(
    request: Request,
    connection_id: str,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="connection",
                resource_id_param="connection_id",
            )
        ),
    ],
) -> DiscoverEntitiesResponse:
    runtime = get_api_runtime(request)
    res = await DiscoverConnectionEntitiesUseCase(
        connection_repo=runtime.connection_repo,
        discovery_connector=runtime.discovery_connector,
        secret_provider=runtime.secret_provider,
        oauth2_token_manager=runtime.oauth2_token_manager,
        mtls_configured=runtime.mtls_configured,
    ).execute(connection_id)
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return DiscoverEntitiesResponse(
        connection_id=connection_id,
        items=[
            DiscoveredEntityResponse(
                name=item.schema.name,
                canonical_entity_type=item.schema.canonical_entity_type,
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
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="connection",
                resource_id_param="connection_id",
            )
        ),
    ],
) -> ConnectionEntitiesResponse:
    runtime = get_api_runtime(request)
    bundle = resolve_module_catalog(runtime)
    res = await SaveConnectionEntitiesUseCase(
        connection_repo=runtime.connection_repo,
        sync_orchestrator=runtime.sync_orchestrator,
        ops_store=runtime.platform_ops_store,
        supported_entity_types=bundle.supported_canonical_entity_types,
    ).execute(
        SaveConnectionEntitiesCommand(
            connection_id=connection_id,
            entities=tuple(
                UpsertConnectionEntityInput(
                    source_entity_name=e.source_entity_name,
                    canonical_entity_type=e.canonical_entity_type,
                    is_enabled=e.is_enabled,
                    sync_mode=e.sync_mode,
                    sync_strategy=e.sync_strategy,
                    sync_from=e.sync_from,
                    sync_from_at_utc=e.sync_from_at_utc,
                    schedule_interval=e.schedule_interval,
                    schema_json=e.entity_schema,
                )
                for e in body.entities
            ),
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return ConnectionEntitiesResponse(items=[entity_to_response(e) for e in res.unwrap()])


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
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="connection",
                resource_id_param="connection_id",
            )
        ),
    ],
    body: TriggerSyncRequest | None = None,
) -> SyncRunResponse:
    runtime = get_api_runtime(request)
    res = await TriggerEntitySyncUseCase(
        connection_repo=runtime.connection_repo,
        sync_run_repo=runtime.sync_run_repo,
        sync_orchestrator=runtime.sync_orchestrator,
        ops_store=runtime.platform_ops_store,
    ).execute(
        TriggerEntitySyncCommand(
            connection_id=connection_id,
            entity_id=entity_id,
            sync_strategy=body.sync_strategy if body is not None else None,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return run_to_response(res.unwrap())


@router.post(
    "/{connection_id}/entities/{entity_id}/stop",
    response_model=StopEntitySyncResponse,
)
async def stop_entity_sync(
    request: Request,
    connection_id: str,
    entity_id: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="connection",
                resource_id_param="connection_id",
            )
        ),
    ],
    body: StopEntitySyncRequest | None = None,
) -> StopEntitySyncResponse:
    runtime = get_api_runtime(request)
    res = await StopEntitySyncUseCase(
        connection_repo=runtime.connection_repo,
        sync_run_repo=runtime.sync_run_repo,
        sync_orchestrator=runtime.sync_orchestrator,
        ops_store=runtime.platform_ops_store,
    ).execute(
        StopEntitySyncCommand(
            connection_id=connection_id,
            entity_id=entity_id,
            scope=(
                EntityStopScope.RUNS_AND_SCHEDULE
                if (body is None or body.clear_schedule)
                else EntityStopScope.RUNS_ONLY
            ),
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    return StopEntitySyncResponse(
        entity=entity_to_response(dto.entity),
        canceled_run_ids=list(dto.canceled_run_ids),
        schedule_cleared=dto.schedule_cleared,
    )


@router.delete(
    "/{connection_id}/entities/{entity_id}",
    status_code=204,
)
async def remove_connection_entity(
    request: Request,
    connection_id: str,
    entity_id: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="connection",
                resource_id_param="connection_id",
            )
        ),
    ],
) -> Response:
    runtime = get_api_runtime(request)
    res = await RemoveConnectionEntityUseCase(
        connection_repo=runtime.connection_repo,
        sync_orchestrator=runtime.sync_orchestrator,
        ops_store=runtime.platform_ops_store,
    ).execute(
        RemoveConnectionEntityCommand(
            connection_id=connection_id,
            entity_id=entity_id,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return Response(status_code=204)


@router.get(
    "/{connection_id}/entities/{entity_id}/runs",
    response_model=SyncRunsListResponse,
)
async def list_entity_runs(
    request: Request,
    connection_id: str,
    entity_id: str,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
                resource_type="connection",
                resource_id_param="connection_id",
            )
        ),
    ],
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> SyncRunsListResponse:
    runtime = get_api_runtime(request)
    res = await ListEntityRunsUseCase(
        connection_repo=runtime.connection_repo,
        sync_run_repo=runtime.sync_run_repo,
    ).execute(
        ListEntityRunsQuery(
            connection_id=connection_id,
            entity_id=entity_id,
            limit=limit,
            offset=offset,
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return SyncRunsListResponse(items=[run_to_response(r) for r in res.unwrap()])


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
        Depends(
            RequireCapability(
                PlatformCapability.OPS_REPLAY_ADMIN,
                resource_type="connection",
                resource_id_param="connection_id",
            )
        ),
    ],
) -> ConnectionEntityResponse:
    runtime = get_api_runtime(request)
    res = await ResetEntityCheckpointUseCase(
        connection_repo=runtime.connection_repo,
        ops_store=runtime.platform_ops_store,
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
    return entity_to_response(res.unwrap())
