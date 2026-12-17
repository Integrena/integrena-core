"""Schema-driven Canonical Data Explorer & Business-Key Orphan Quality endpoints."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel

from authz import PlatformCapability
from energy_api_plugin.application import (
    GetDataEntityRecordDetailQuery,
    GetDataEntityRecordDetailUseCase,
    GetOrphanQualityReportUseCase,
    ListDataEntitiesUseCase,
    ListDataEntityRecordsQuery,
    ListDataEntityRecordsUseCase,
    default_entity_handler_registry,
)
from energy_api_plugin.routers._data_projection import (
    EntityRecordDetailResponse,
    build_entity_record_detail_response,
    build_entity_records_response,
    resolve_pii_visibility_mode,
    serialize_columns,
)
from energy_api_plugin.state import require_energy_ops_store, require_energy_state
from energy_canonical import MeterEventCategory, MeterEventSeverity
from http_api import (
    AuthenticatedOperator,
    EntityColumnSchemaResponse,
    EntityRecordsResponse,
    RequireCapability,
    get_api_host,
    raise_http_for_domain_error,
)

router = APIRouter(prefix="/api/v1/data", tags=["data"])


class DataEntityCatalogItemResponse(BaseModel):
    entity_key: str
    label: str
    canonical_entity_type: str
    primary_key: str
    storage_tier: str
    pii_protected: bool
    total_count: int
    columns: list[EntityColumnSchemaResponse]


class ListDataEntitiesResponse(BaseModel):
    entities: list[DataEntityCatalogItemResponse]


class OrphanQualityCheckResponse(BaseModel):
    check_key: str
    label: str
    source_entity_key: str
    target_entity_key: str
    orphan_count: int
    sample_keys: list[str]


class OrphanQualityResponse(BaseModel):
    total_orphan_count: int
    checks: list[OrphanQualityCheckResponse]


@router.get("/entities", response_model=ListDataEntitiesResponse)
async def list_data_entities(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="data")),
    ],
) -> ListDataEntitiesResponse:
    state = require_energy_state(request)
    ops_store = require_energy_ops_store(state)
    registry = default_entity_handler_registry()
    res = await ListDataEntitiesUseCase(ops_store=ops_store, registry=registry).execute()
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return ListDataEntitiesResponse(
        entities=[
            DataEntityCatalogItemResponse(
                entity_key=entry.spec.entity_key.value,
                label=entry.spec.label,
                canonical_entity_type=entry.spec.canonical_type_label,
                primary_key=entry.spec.primary_key,
                storage_tier=entry.spec.storage_tier.value,
                pii_protected=entry.spec.pii_protected,
                total_count=entry.total_count,
                columns=serialize_columns(entry.spec),
            )
            for entry in res.unwrap()
        ]
    )


@router.get("/entities/{entity_key}/records", response_model=EntityRecordsResponse)
async def list_entity_records(
    request: Request,
    entity_key: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
                resource_type="data",
                resource_id_param="entity_key",
            )
        ),
    ],
    q: Annotated[str | None, Query(max_length=256)] = None,
    connection_id: Annotated[str | None, Query(max_length=64)] = None,
    event_category: Annotated[MeterEventCategory | None, Query()] = None,
    severity: Annotated[MeterEventSeverity | None, Query()] = None,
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
    spec = registry.resolve_spec(entity_key)
    visibility_mode = await resolve_pii_visibility_mode(
        request,
        operator=operator,
        spec=spec,
    )
    res = await ListDataEntityRecordsUseCase(
        ops_store=ops_store,
        audit_store=host.platform_ops_store,
        silver_query=state.silver_query,
        connection_repo=state.connection_repo,
        registry=registry,
    ).execute(
        ListDataEntityRecordsQuery(
            entity_key=entity_key,
            query=q,
            connection_id=connection_id,
            event_category=event_category,
            severity=severity,
            status=status,
            hes_vendor=hes_vendor,
            batch_id=batch_id,
            obis_code=obis_code,
            limit=limit,
            offset=offset,
            visibility_mode=visibility_mode,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return build_entity_records_response(res.unwrap())


@router.get("/entities/{entity_key}/records/{record_id}", response_model=EntityRecordDetailResponse)
async def get_entity_record_detail(
    request: Request,
    entity_key: str,
    record_id: str,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                PlatformCapability.OPS_VIEWER,
                resource_type="data",
                resource_id_param="record_id",
            )
        ),
    ],
) -> EntityRecordDetailResponse:
    host = get_api_host(request)
    state = require_energy_state(request)
    ops_store = require_energy_ops_store(state)
    registry = default_entity_handler_registry()
    spec = registry.resolve_spec(entity_key)
    visibility_mode = await resolve_pii_visibility_mode(
        request,
        operator=operator,
        spec=spec,
        record_id=record_id,
    )
    res = await GetDataEntityRecordDetailUseCase(
        ops_store=ops_store,
        audit_store=host.platform_ops_store,
        registry=registry,
        delivery_workflow_id_resolver=host.plugin_extensions.delivery_workflow_id_resolver,
    ).execute(
        GetDataEntityRecordDetailQuery(
            entity_key=entity_key,
            record_id=record_id,
            visibility_mode=visibility_mode,
        ),
        operator=operator,
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    return build_entity_record_detail_response(res.unwrap())


@router.get("/quality/orphans", response_model=OrphanQualityResponse)
async def get_orphan_quality_report(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.OPS_VIEWER, resource_type="data_quality")),
    ],
) -> OrphanQualityResponse:
    state = require_energy_state(request)
    ops_store = require_energy_ops_store(state)
    res = await GetOrphanQualityReportUseCase(ops_store=ops_store).execute()
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    report = res.unwrap()
    return OrphanQualityResponse(
        total_orphan_count=report.total_orphan_count,
        checks=[
            OrphanQualityCheckResponse(
                check_key=c.check_key,
                label=c.label,
                source_entity_key=c.source_entity_key,
                target_entity_key=c.target_entity_key,
                orphan_count=c.orphan_count,
                sample_keys=list(c.sample_keys),
            )
            for c in report.checks
        ],
    )
