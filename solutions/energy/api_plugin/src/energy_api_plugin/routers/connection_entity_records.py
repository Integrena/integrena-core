"""FastAPI routes for connection-scoped Energy Data Explorer record and lineage inspection."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request

from authz import PlatformCapability
from energy_api_plugin.application import (
    GetConnectionEntityRecordDetailQuery,
    GetConnectionEntityRecordDetailUseCase,
    ListConnectionEntityRecordsQuery,
    ListConnectionEntityRecordsUseCase,
    default_entity_handler_registry,
    resolve_connection_entity_target,
)
from energy_api_plugin.routers._data_projection import (
    EntityRecordDetailResponse,
    build_entity_record_detail_response,
    build_entity_records_response,
    resolve_pii_visibility_mode,
)
from energy_api_plugin.state import require_energy_ops_store, require_energy_state
from http_api import (
    AuthenticatedOperator,
    EntityRecordsResponse,
    RequireCapability,
    get_api_host,
    raise_http_for_domain_error,
)

router = APIRouter(prefix="/api/v1/connections", tags=["connections"])


@router.get(
    "/{connection_id}/entities/{entity_id}/records",
    response_model=EntityRecordsResponse,
)
async def list_connection_entity_records(
    request: Request,
    connection_id: str,
    entity_id: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
                resource_type="connection",
                resource_id_param="connection_id",
            )
        ),
    ],
    q: Annotated[str | None, Query(max_length=256)] = None,
    status: Annotated[str | None, Query(max_length=64)] = None,
    hes_vendor: Annotated[str | None, Query(max_length=64)] = None,
    batch_id: Annotated[str | None, Query(max_length=64)] = None,
    obis_code: Annotated[str | None, Query(max_length=64)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> EntityRecordsResponse:
    host = get_api_host(request)
    state = require_energy_state(request)
    ops_store = require_energy_ops_store(state)
    registry = default_entity_handler_registry()
    target_res = await resolve_connection_entity_target(
        connection_repo=state.connection_repo,
        connection_id=connection_id,
        entity_id=entity_id,
        registry=registry,
    )
    if target_res.is_err:
        raise_http_for_domain_error(target_res.unwrap_err())
    resolved_target = target_res.unwrap()
    _, spec = resolved_target
    visibility_mode = await resolve_pii_visibility_mode(
        request,
        operator=operator,
        spec=spec,
    )
    res = await ListConnectionEntityRecordsUseCase(
        ops_store=ops_store,
        audit_store=host.platform_ops_store,
        silver_query=state.silver_query,
        connection_repo=state.connection_repo,
        registry=registry,
    ).execute(
        ListConnectionEntityRecordsQuery(
            connection_id=connection_id,
            entity_id=entity_id,
            query=q,
            status=status,
            hes_vendor=hes_vendor,
            batch_id=batch_id,
            obis_code=obis_code,
            limit=limit,
            offset=offset,
            visibility_mode=visibility_mode,
        ),
        operator=operator,
        resolved_target=resolved_target,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return build_entity_records_response(res.unwrap())


@router.get(
    "/{connection_id}/entities/{entity_id}/records/{record_id}",
    response_model=EntityRecordDetailResponse,
)
async def get_connection_entity_record_detail(
    request: Request,
    connection_id: str,
    entity_id: str,
    record_id: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
                resource_type="connection",
                resource_id_param="connection_id",
            )
        ),
    ],
) -> EntityRecordDetailResponse:
    host = get_api_host(request)
    state = require_energy_state(request)
    ops_store = require_energy_ops_store(state)
    registry = default_entity_handler_registry()
    target_res = await resolve_connection_entity_target(
        connection_repo=state.connection_repo,
        connection_id=connection_id,
        entity_id=entity_id,
        registry=registry,
    )
    if target_res.is_err:
        raise_http_for_domain_error(target_res.unwrap_err())
    resolved_target = target_res.unwrap()
    _, spec = resolved_target
    visibility_mode = await resolve_pii_visibility_mode(
        request,
        operator=operator,
        spec=spec,
        record_id=record_id,
    )
    res = await GetConnectionEntityRecordDetailUseCase(
        ops_store=ops_store,
        audit_store=host.platform_ops_store,
        connection_repo=state.connection_repo,
        registry=registry,
        delivery_workflow_id_resolver=host.plugin_extensions.delivery_workflow_id_resolver,
    ).execute(
        GetConnectionEntityRecordDetailQuery(
            connection_id=connection_id,
            entity_id=entity_id,
            record_id=record_id,
            visibility_mode=visibility_mode,
        ),
        operator=operator,
        resolved_target=resolved_target,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return build_entity_record_detail_response(res.unwrap())
