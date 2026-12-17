"""Outbound Delivery Ledger list and Stage 3 Audited Delivery Replay HTTP endpoints."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Query, Request
from pydantic import AwareDatetime, BaseModel, Field

from api.application import (
    GetDeliveryDetailQuery,
    GetDeliveryDetailUseCase,
    ListDeliveriesQuery,
    ListDeliveriesUseCase,
    ReplayDeliveryCommand,
    ReplayDeliveryUseCase,
)
from api.auth import RequireCapability, get_api_runtime
from api.ports import AuthenticatedOperator, PiiVisibilityMode
from api.routers._data_projection import resolve_resource_pii_visibility_mode
from api.routers.errors import raise_http_for_domain_error, require_ops_store
from audit import (
    OperatorAuditEntry,
    PlatformAuditAction,
)
from authz import UtilityCapability
from delivery_ledger import DeliveryStatus
from energy_canonical import DeliverySourceRefType
from seedwork import JsonDict

_NON_PII_DELIVERY_SOURCE_TYPES: frozenset[DeliverySourceRefType] = frozenset(
    {
        DeliverySourceRefType.METER_EVENT,
        DeliverySourceRefType.METER_EVENT_CLUSTER,
        DeliverySourceRefType.BATCH,
        DeliverySourceRefType.EXTRACTION_SLICE,
    }
)

router = APIRouter(prefix="/api/v1/deliveries", tags=["deliveries"])


class DeliveryLedgerResponse(BaseModel):
    id: str
    idempotency_key: str
    target_system: str
    transport: str
    source_ref_type: str
    source_ref_id: str
    correlation_id: str | None = None
    status: str
    attempt_count: int
    http_status_code: int | None = None
    external_ack_id: str | None = None
    payload_sha256: str
    outbound_payload_uri: str | None = None
    error_code: str | None = None
    error_detail: str | None = None
    record_count: int
    created_at_utc: datetime
    delivered_at_utc: datetime | None = None


class DeliveryDetailResponse(DeliveryLedgerResponse):
    request_payload_json: JsonDict | None = None
    response_payload_json: JsonDict | None = None
    updated_at_utc: datetime
    workflow_id: str | None = None


class DeliveriesListResponse(BaseModel):
    items: list[DeliveryLedgerResponse]
    total_count: int


class DeliveryReplayRequest(BaseModel):
    reason: str = Field(..., min_length=1, max_length=500)
    idempotency_key: str | None = Field(default=None, max_length=256)


class DeliveryReplayResponse(BaseModel):
    delivery_id: str
    replay_id: str
    new_trace_id: str
    audit_log_id: str
    was_idempotency_hit: bool = False


@router.get("", response_model=DeliveriesListResponse)
async def list_deliveries(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(UtilityCapability.OPS_VIEWER, resource_type="delivery_ledger")),
    ],
    target_system: Annotated[str | None, Query(max_length=64)] = None,
    status: Annotated[DeliveryStatus | None, Query()] = None,
    correlation_id: Annotated[str | None, Query(max_length=128)] = None,
    external_ack_id: Annotated[str | None, Query(max_length=256)] = None,
    from_utc: Annotated[AwareDatetime | None, Query()] = None,
    to_utc: Annotated[AwareDatetime | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> DeliveriesListResponse:
    runtime = get_api_runtime(request)
    ops_store = require_ops_store(runtime)
    page_res = await ListDeliveriesUseCase(ops_store=ops_store).execute(
        ListDeliveriesQuery(
            target_system=target_system,
            status=status,
            correlation_id=correlation_id,
            external_ack_id=external_ack_id,
            from_utc=from_utc,
            to_utc=to_utc,
            limit=limit,
            offset=offset,
        )
    )
    if page_res.is_err:
        raise_http_for_domain_error(page_res.unwrap_err())
    page = page_res.unwrap()
    return DeliveriesListResponse(
        items=[
            DeliveryLedgerResponse(
                id=e.id,
                idempotency_key=e.idempotency_key,
                target_system=e.target_system,
                transport=e.transport.value,
                source_ref_type=e.source_ref_type,
                source_ref_id=e.source_ref_id,
                correlation_id=e.correlation_id,
                status=e.status.value,
                attempt_count=e.attempt_count,
                http_status_code=e.http_status_code,
                external_ack_id=e.external_ack_id,
                payload_sha256=e.payload_sha256,
                outbound_payload_uri=e.outbound_payload_uri,
                error_code=e.error_code,
                error_detail=e.error_detail,
                record_count=e.record_count,
                created_at_utc=e.created_at_utc,
                delivered_at_utc=e.delivered_at_utc,
            )
            for e in page.items
        ],
        total_count=page.total_count,
    )


@router.get("/{delivery_id}", response_model=DeliveryDetailResponse)
async def get_delivery_detail(
    delivery_id: str,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                UtilityCapability.OPS_VIEWER,
                resource_type="delivery_ledger",
                resource_id_param="delivery_id",
            )
        ),
    ],
) -> DeliveryDetailResponse:
    runtime = get_api_runtime(request)
    ops_store = require_ops_store(runtime)
    res = await GetDeliveryDetailUseCase(ops_store=ops_store).execute(
        GetDeliveryDetailQuery(delivery_id=delivery_id)
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    detail = res.unwrap()
    e = detail.entry
    redact_payloads = True
    if e.source_ref_type in _NON_PII_DELIVERY_SOURCE_TYPES:
        redact_payloads = False
    else:
        pii_mode = await resolve_resource_pii_visibility_mode(
            request,
            operator=operator,
            resource_type=f"delivery_ledger:{e.source_ref_type.lower()}",
            resource_id=e.id,
        )
        if pii_mode is PiiVisibilityMode.UNMASKED:
            audit_res = await ops_store.append_audit_log(
                OperatorAuditEntry.create(
                    actor_subject=operator.subject,
                    action=PlatformAuditAction.PII_RECORD_VIEW.value,
                    resource_type="delivery_ledger",
                    resource_id=e.id,
                    reason="Viewed unmasked outbound delivery payload",
                    metadata=operator.audit_context_metadata(),
                )
            )
            if audit_res.is_err:
                raise_http_for_domain_error(audit_res.unwrap_err())
            redact_payloads = False
    return DeliveryDetailResponse(
        id=e.id,
        idempotency_key=e.idempotency_key,
        target_system=e.target_system,
        transport=e.transport.value,
        source_ref_type=e.source_ref_type,
        source_ref_id=e.source_ref_id,
        correlation_id=e.correlation_id,
        status=e.status.value,
        attempt_count=e.attempt_count,
        http_status_code=e.http_status_code,
        external_ack_id=e.external_ack_id,
        payload_sha256=e.payload_sha256,
        outbound_payload_uri=e.outbound_payload_uri,
        error_code=e.error_code,
        error_detail=e.error_detail,
        record_count=e.record_count,
        created_at_utc=e.created_at_utc,
        updated_at_utc=e.updated_at_utc,
        delivered_at_utc=e.delivered_at_utc,
        request_payload_json=None if redact_payloads else e.request_payload_json,
        response_payload_json=None if redact_payloads else e.response_payload_json,
        workflow_id=detail.workflow_id,
    )


@router.post(
    "/{delivery_id}/replay",
    response_model=DeliveryReplayResponse,
    status_code=202,
)
async def replay_delivery(
    delivery_id: str,
    body: DeliveryReplayRequest,
    request: Request,
    operator: Annotated[
        AuthenticatedOperator,
        Depends(
            RequireCapability(
                UtilityCapability.OPS_REPLAY_ADMIN,
                resource_type="delivery_ledger",
                resource_id_param="delivery_id",
            )
        ),
    ],
    idempotency_key_header: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> DeliveryReplayResponse:
    runtime = get_api_runtime(request)
    ops_store = require_ops_store(runtime)
    body_idem = body.idempotency_key.strip() if body.idempotency_key else ""
    header_idem = idempotency_key_header.strip() if idempotency_key_header else ""
    resolved_idem_key = body_idem or header_idem or None
    res = await ReplayDeliveryUseCase(
        ops_store=ops_store,
        replay_coordinator=runtime.replay_coordinator,
    ).execute(
        ReplayDeliveryCommand(
            delivery_id=delivery_id,
            actor_subject=operator.subject,
            reason=body.reason,
            idempotency_key=resolved_idem_key,
            audit_metadata=operator.audit_context_metadata(),
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    out = res.unwrap()
    return DeliveryReplayResponse(
        delivery_id=out.delivery_id,
        replay_id=out.replay_id,
        new_trace_id=out.new_trace_id,
        audit_log_id=out.audit_log_id,
        was_idempotency_hit=out.was_idempotency_hit,
    )
