"""Public passive inbound webhook ingress route (/api/v1/ingress/{endpoint_slug})."""

from __future__ import annotations

import contextlib
from contextlib import AbstractContextManager

from fastapi import APIRouter, Request

from api.application.webhooks import ReceiveIngressWebhookCommand, ReceiveIngressWebhookUseCase
from api.ports import resolve_module_catalog
from api.routers.webhooks.schemas import IngressAcceptedResponse
from api.runtime import get_api_runtime
from http_api import raise_http_for_domain_error
from seedwork import NotFoundError, PayloadTooLargeError, TransientError

router = APIRouter(prefix="/api/v1", tags=["ingress"])

MAX_WEBHOOK_BODY_BYTES = 2 * 1024 * 1024  # 2 MiB hard HTTP ingestion ceiling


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
    "/ingress/{endpoint_slug}",
    response_model=IngressAcceptedResponse,
    status_code=202,
)
async def receive_ingress_webhook(
    request: Request,
    endpoint_slug: str,
) -> IngressAcceptedResponse:
    """Universal clean domain-agnostic ingress URL multiplexing DATA sync & COMMAND workflows."""
    runtime = get_api_runtime(request)
    bundle = resolve_module_catalog(runtime)
    raw_body = await _read_bounded_body(request, max_bytes=MAX_WEBHOOK_BODY_BYTES)
    scope_cm: AbstractContextManager[None] = contextlib.nullcontext()
    if runtime.webhook_directory is not None:
        if runtime.ingress_tenant_binder is None:
            raise_http_for_domain_error(
                TransientError(
                    code="TENANCY_BINDER_UNAVAILABLE",
                    message="Multi-tenant ingress tenant binder is not wired.",
                    remediation_hint="Wait for startup readiness or verify tenancy configuration.",
                )
            )
        binding_res = await runtime.webhook_directory.resolve_slug(endpoint_slug)
        if binding_res.is_err:
            raise_http_for_domain_error(binding_res.unwrap_err())
        binding = binding_res.unwrap()
        if binding is None or not binding.is_active:
            raise_http_for_domain_error(
                NotFoundError(
                    code="WEBHOOK_ENDPOINT_NOT_FOUND",
                    message=f"Webhook endpoint '{endpoint_slug}' was not found.",
                    remediation_hint="Verify the webhook endpoint slug and active status.",
                )
            )
        scope_cm = runtime.ingress_tenant_binder(binding.tenant_id, binding.app_slug)

    with scope_cm:
        res = await ReceiveIngressWebhookUseCase(
            webhook_endpoint_repo=runtime.webhook_endpoint_repo,
            raw_event_repo=runtime.raw_event_repo,
            connection_repo=runtime.connection_repo,
            sync_run_repo=runtime.sync_run_repo,
            sync_orchestrator=runtime.sync_orchestrator,
            ingress_dispatcher=runtime.ingress_dispatcher,
            command_correlation_resolver=runtime.module_extensions.command_correlation_resolver,
            object_storage=runtime.object_storage,
            secret_provider=runtime.secret_provider,
            trusted_proxy_cidrs=runtime.trusted_proxy_cidrs,
            allowed_command_workflows=bundle.webhook_command_workflows,
        ).execute(
            ReceiveIngressWebhookCommand(
                endpoint_slug=endpoint_slug,
                raw_body=raw_body,
                headers=dict(request.headers.items()),
                query_params=dict(request.query_params.items()),
                peer_ip=request.client.host if request.client is not None else None,
            )
        )
    if res.is_err:
        raise_http_for_domain_error(res.unwrap_err())
    dto = res.unwrap()
    return IngressAcceptedResponse(
        raw_event_id=dto.raw_event_id,
        correlation_id=dto.correlation_id,
        endpoint_slug=dto.endpoint_slug,
        event_name=dto.event_name,
        payload_semantic=dto.payload_semantic.value,
        dispatch_mode=dto.dispatch_mode.value,
        target_ref=dto.target_ref,
        sync_run_id=dto.sync_run_id,
        workflow_id=dto.workflow_id,
        records_accepted=dto.records_accepted,
        late_callback_recorded=dto.late_callback_recorded,
    )
