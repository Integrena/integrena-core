"""Read-only Connections & mTLS X.509 Certificate Health HTTP endpoint."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel

from api.application import GetConnectionsHealthUseCase
from api.auth import RequireCapability, get_api_runtime
from api.ports import AuthenticatedOperator
from api.routers.errors import raise_http_for_domain_error
from authz import UtilityCapability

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
    items = res.unwrap()
    return ConnectionsHealthResponse(
        items=[
            ConnectionHealthItemResponse(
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
            for c in items
        ]
    )
