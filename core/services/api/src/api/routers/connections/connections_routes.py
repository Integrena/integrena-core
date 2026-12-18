"""FastAPI routes for Connection health, connector catalog, CRUD, probing, and runs."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request, Response

from api.application import (
    CreateConnectionCommand,
    CreateConnectionUseCase,
    DeleteConnectionUseCase,
    GetConnectionDetailUseCase,
    GetConnectionsHealthUseCase,
    ListConnectionRunsQuery,
    ListConnectionRunsUseCase,
    ListConnectionsUseCase,
    ListConnectorCatalogUseCase,
    TestConnectionUseCase,
    UpdateConnectionCommand,
    UpdateConnectionUseCase,
)
from api.ports import AuthenticatedOperator, resolve_module_catalog
from api.routers.connections.schemas import (
    ActiveConnectionCardResponse,
    ConnectionDetailResponse,
    ConnectionListResponse,
    ConnectionsHealthResponse,
    ConnectionSpecResponse,
    ConnectionTestResponse,
    ConnectorCatalogItemResponse,
    ConnectorCatalogResponse,
    CreateConnectionRequest,
    SyncRunsListResponse,
    UpdateConnectionRequest,
    entity_to_response,
    health_to_response,
    run_to_response,
    spec_to_response,
)
from api.runtime import get_api_runtime
from authz import PlatformCapability
from http_api import RequireCapability, raise_http_for_domain_error
from seedwork import UNSET

router = APIRouter(prefix="/api/v1/connections", tags=["connections"])


@router.get("/health", response_model=ConnectionsHealthResponse)
async def get_connections_health(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="connection")),
    ],
) -> ConnectionsHealthResponse:
    runtime = get_api_runtime(request)
    res = await GetConnectionsHealthUseCase(connection_health=runtime.connection_health).execute()
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return ConnectionsHealthResponse(items=[health_to_response(c) for c in res.unwrap()])


@router.get("/catalog", response_model=ConnectorCatalogResponse)
async def list_connector_catalog(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="connection")),
    ],
) -> ConnectorCatalogResponse:
    bundle = resolve_module_catalog(get_api_runtime(request))
    items = ListConnectorCatalogUseCase(catalog=bundle.connector_catalog).execute()
    return ConnectorCatalogResponse(
        items=[
            ConnectorCatalogItemResponse(
                vendor=item.vendor,
                name=item.name,
                category=str(item.category),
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
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="connection")),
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
                connection=spec_to_response(item.connection),
                entity_count=item.entity_count,
                enabled_entity_count=item.enabled_entity_count,
                total_records_synced=item.total_records_synced,
                last_synced_at_utc=item.last_synced_at_utc,
                health=health_to_response(item.health) if item.health is not None else None,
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
        Depends(RequireCapability(PlatformCapability.OPS_OPERATOR, resource_type="connection")),
    ],
) -> ConnectionSpecResponse:
    runtime = get_api_runtime(request)
    bundle = resolve_module_catalog(runtime)
    res = await CreateConnectionUseCase(
        connection_repo=runtime.connection_repo,
        ops_store=runtime.platform_ops_store,
        allow_http_endpoints=runtime.allow_http_endpoints,
        allowed_cert_root=runtime.mtls_dir,
        ssrf_policy=runtime.ssrf_policy,
        allowed_categories=bundle.allowed_connection_categories,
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
    return spec_to_response(res.unwrap())


@router.get("/{connection_id}", response_model=ConnectionDetailResponse)
async def get_connection_detail(
    request: Request,
    connection_id: str,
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
        connection=spec_to_response(dto.connection),
        entities=[entity_to_response(e) for e in dto.entities],
        recent_runs=[run_to_response(r) for r in dto.recent_runs],
        health=health_to_response(dto.health) if dto.health is not None else None,
    )


@router.patch("/{connection_id}", response_model=ConnectionSpecResponse)
async def update_connection(
    request: Request,
    connection_id: str,
    body: UpdateConnectionRequest,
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
) -> ConnectionSpecResponse:
    runtime = get_api_runtime(request)
    res = await UpdateConnectionUseCase(
        connection_repo=runtime.connection_repo,
        ops_store=runtime.platform_ops_store,
        oauth2_token_store=runtime.oauth2_token_store,
        allow_http_endpoints=runtime.allow_http_endpoints,
        allowed_cert_root=runtime.mtls_dir,
        ssrf_policy=runtime.ssrf_policy,
    ).execute(
        UpdateConnectionCommand(
            connection_id=connection_id,
            name=body.name,
            endpoint_url=body.endpoint_url,
            auth_type=body.auth_type,
            secret_ref=(body.secret_ref if "secret_ref" in body.model_fields_set else UNSET),
            mtls_cert_path=(
                body.mtls_cert_path if "mtls_cert_path" in body.model_fields_set else UNSET
            ),
            status=body.status,
            public_config_json=body.public_config_json,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return spec_to_response(res.unwrap())


@router.delete("/{connection_id}", status_code=204)
async def delete_connection(
    request: Request,
    connection_id: str,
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
) -> Response:
    runtime = get_api_runtime(request)
    res = await DeleteConnectionUseCase(
        connection_repo=runtime.connection_repo,
        sync_orchestrator=runtime.sync_orchestrator,
        ops_store=runtime.platform_ops_store,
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
        Depends(
            RequireCapability(
                PlatformCapability.OPS_OPERATOR,
                resource_type="connection",
                resource_id_param="connection_id",
            )
        ),
    ],
) -> ConnectionTestResponse:
    runtime = get_api_runtime(request)
    res = await TestConnectionUseCase(
        connection_repo=runtime.connection_repo,
        discovery_connector=runtime.discovery_connector,
        secret_provider=runtime.secret_provider,
        oauth2_token_manager=runtime.oauth2_token_manager,
        allow_http_endpoints=runtime.allow_http_endpoints,
        mtls_dir=runtime.mtls_dir,
        mtls_configured=runtime.mtls_configured,
        ssrf_policy=runtime.ssrf_policy,
    ).execute(connection_id)
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    return ConnectionTestResponse(
        connection=spec_to_response(dto.connection),
        status=dto.status.value,
        detail=dto.detail,
        tested_at_utc=dto.tested_at_utc,
    )


@router.get("/{connection_id}/runs", response_model=SyncRunsListResponse)
async def list_connection_runs(
    request: Request,
    connection_id: str,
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
    res = await ListConnectionRunsUseCase(
        connection_repo=runtime.connection_repo,
        sync_run_repo=runtime.sync_run_repo,
    ).execute(ListConnectionRunsQuery(connection_id=connection_id, limit=limit, offset=offset))
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return SyncRunsListResponse(items=[run_to_response(r) for r in res.unwrap()])
