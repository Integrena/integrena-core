"""HMAC-SHA256 verified inbound webhook receiver for Connection entities."""

from __future__ import annotations

from fastapi import APIRouter, Request
from pydantic import BaseModel

from api.application import (
    ReceiveConnectionWebhookCommand,
    ReceiveConnectionWebhookUseCase,
)
from api.auth import get_api_runtime
from api.routers.errors import raise_http_for_domain_error
from seedwork import PayloadTooLargeError

router = APIRouter(prefix="/api/v1/webhooks", tags=["webhooks"])

MAX_WEBHOOK_BODY_BYTES = 2 * 1024 * 1024  # 2 MiB hard HTTP ingestion ceiling


class WebhookAcceptedResponse(BaseModel):
    sync_run_id: str
    workflow_id: str
    correlation_id: str
    records_accepted: int


async def _read_bounded_body(request: Request, *, max_bytes: int) -> bytes:
    """Stream request body with an early 413 cutoff so oversized payloads never exhaust RAM."""
    chunks: list[bytes] = []
    total = 0
    async for chunk in request.stream():
        total += len(chunk)
        if total > max_bytes:
            raise_http_for_domain_error(
                PayloadTooLargeError(
                    code="PAYLOAD_TOO_LARGE",
                    message=f"Webhook body exceeds maximum allowed size of {max_bytes} bytes.",
                    remediation_hint="Batch webhook deliveries under 2 MiB per HTTP request.",
                )
            )
        chunks.append(chunk)
    return b"".join(chunks)


@router.post(
    "/connections/{connection_id}/{entity_id}",
    response_model=WebhookAcceptedResponse,
    status_code=202,
)
async def receive_connection_webhook(
    request: Request,
    connection_id: str,
    entity_id: str,
) -> WebhookAcceptedResponse:
    runtime = get_api_runtime(request)
    raw_body = await _read_bounded_body(request, max_bytes=MAX_WEBHOOK_BODY_BYTES)
    res = await ReceiveConnectionWebhookUseCase(
        connection_repo=runtime.connection_repo,
        sync_run_repo=runtime.sync_run_repo,
        sync_orchestrator=runtime.sync_orchestrator,
        raw_event_repo=runtime.raw_event_repo,
        object_storage=runtime.object_storage,
        secret_provider=runtime.secret_provider,
    ).execute(
        ReceiveConnectionWebhookCommand(
            connection_id=connection_id,
            entity_id=entity_id,
            raw_body=raw_body,
            signature_header=request.headers.get("X-Integrena-Signature"),
            timestamp_header=request.headers.get("X-Integrena-Timestamp"),
        )
    )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    return WebhookAcceptedResponse(
        sync_run_id=dto.sync_run_id,
        workflow_id=dto.workflow_id,
        correlation_id=dto.correlation_id,
        records_accepted=dto.records_accepted,
    )
