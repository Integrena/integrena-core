"""Immutable Operator Audit Log HTTP endpoint (security:auditor capability)."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from pydantic import AwareDatetime, BaseModel

from api.application import ListAuditLogQuery, ListAuditLogUseCase
from api.auth import RequireCapability, get_api_runtime
from api.ports import AuthenticatedOperator
from api.routers.errors import require_ops_store
from authz import PlatformCapability

router = APIRouter(prefix="/api/v1/audit-log", tags=["audit-log"])


class AuditLogItemResponse(BaseModel):
    id: str
    actor_subject: str
    action: str
    resource_type: str
    resource_id: str
    reason: str
    metadata: dict[str, str]
    created_at_utc: datetime


class AuditLogListResponse(BaseModel):
    items: list[AuditLogItemResponse]
    total_count: int


@router.get("", response_model=AuditLogListResponse)
async def list_audit_log(
    request: Request,
    _operator: Annotated[
        AuthenticatedOperator,
        Depends(RequireCapability(PlatformCapability.SECURITY_AUDITOR, resource_type="audit_log")),
    ],
    actor_subject: Annotated[str | None, Query()] = None,
    action: Annotated[str | None, Query()] = None,
    resource_type: Annotated[str | None, Query()] = None,
    resource_id: Annotated[str | None, Query()] = None,
    from_utc: Annotated[AwareDatetime | None, Query()] = None,
    to_utc: Annotated[AwareDatetime | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> AuditLogListResponse:
    runtime = get_api_runtime(request)
    ops_store = require_ops_store(runtime)
    page = await ListAuditLogUseCase(ops_store=ops_store).execute(
        ListAuditLogQuery(
            actor_subject=actor_subject,
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            from_utc=from_utc,
            to_utc=to_utc,
            limit=limit,
            offset=offset,
        )
    )
    return AuditLogListResponse(
        items=[
            AuditLogItemResponse(
                id=e.id,
                actor_subject=e.actor_subject,
                action=e.action,
                resource_type=e.resource_type,
                resource_id=e.resource_id,
                reason=e.reason,
                metadata=dict(e.metadata),
                created_at_utc=e.created_at_utc,
            )
            for e in page.items
        ],
        total_count=page.total_count,
    )
