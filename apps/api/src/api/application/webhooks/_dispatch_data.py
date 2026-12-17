"""Pure Layer-1 DATA route dispatcher for verified inbound webhook payloads."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime

import structlog

from api.application.webhooks._shared import extract_records, mark_raw_event_failed
from api.application.webhooks.responses import IngressAcceptedDto
from api.ports import ConnectionSyncOrchestratorPort
from audit import RawEventAudit, RawEventAuditRepositoryPort
from connections import (
    ConnectionRepositoryPort,
    SyncMode,
    SyncRun,
    SyncRunRepositoryPort,
    SyncTriggerType,
)
from security import scrub_string_value
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
)
from webhooks import PayloadSemantic, WebhookDispatchMode, WebhookEndpoint, WebhookEventRoute

logger = structlog.get_logger(__name__)


async def dispatch_data_route(
    *,
    raw_event_repo: RawEventAuditRepositoryPort | None,
    connection_repo: ConnectionRepositoryPort | None,
    sync_run_repo: SyncRunRepositoryPort | None,
    sync_orchestrator: ConnectionSyncOrchestratorPort | None,
    endpoint: WebhookEndpoint,
    route: WebhookEventRoute,
    decoded: object,
    saved_raw: RawEventAudit,
    correlation_id: str,
    event_name: str | None,
    now: datetime,
) -> Result[IngressAcceptedDto, DomainError]:
    """Validate DATA route target entity ownership, queue SyncRun, and trigger entity sync."""
    if connection_repo is None or sync_run_repo is None or sync_orchestrator is None:
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=503,
            reason_code="DATA_SYNC_DISPATCH_UNAVAILABLE",
            now=now,
        )
        return Result.fail(
            TransientError(
                code="DATA_SYNC_DISPATCH_UNAVAILABLE",
                message="Connection sync dependencies are not wired for DATA ingress routes.",
                remediation_hint="Wire connection_repo, sync_run_repo, and sync_orchestrator.",
            )
        )
    records = extract_records(decoded)
    if records is None:
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=422,
            reason_code="INVALID_WEBHOOK_PAYLOAD",
            now=now,
        )
        return Result.fail(
            ValidationError(
                code="INVALID_WEBHOOK_PAYLOAD",
                message="DATA ingress payload must be a JSON object or array of objects.",
                remediation_hint="Send a JSON record object or {'records': [...]} payload.",
            )
        )
    entity = await connection_repo.get_entity_by_id(route.target_ref)
    if entity is None:
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=404,
            reason_code="CONNECTION_ENTITY_NOT_FOUND",
            now=now,
        )
        return Result.fail(
            NotFoundError(
                code="CONNECTION_ENTITY_NOT_FOUND",
                message=f"Target sync entity '{route.target_ref}' was not found.",
                remediation_hint="Verify the target_ref on this DATA webhook event route.",
            )
        )
    if (
        endpoint.bound_connection_id is not None
        and entity.connection_id != endpoint.bound_connection_id
    ):
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=409,
            reason_code="ROUTE_ENTITY_CONNECTION_MISMATCH",
            now=now,
        )
        return Result.fail(
            ConflictError(
                code="ROUTE_ENTITY_CONNECTION_MISMATCH",
                message=(
                    f"Target sync entity '{route.target_ref}' does not belong to bound "
                    f"connection '{endpoint.bound_connection_id}'."
                ),
                remediation_hint="Update this DATA route to target an entity owned by the bound connection.",
            )
        )
    if not entity.is_enabled or entity.sync_mode is not SyncMode.WEBHOOK:
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=409,
            reason_code="WEBHOOK_NOT_ENABLED",
            now=now,
        )
        return Result.fail(
            ConflictError(
                code="WEBHOOK_NOT_ENABLED",
                message=f"Entity '{entity.source_entity_name}' is not enabled for WEBHOOK sync.",
                remediation_hint="Set sync_mode to WEBHOOK on the target entity.",
            )
        )
    saved_run_res = await sync_run_repo.save_run(
        SyncRun.queued(
            connection_entity_id=entity.id,
            trigger_type=SyncTriggerType.WEBHOOK,
            correlation_id=correlation_id,
            sync_strategy=entity.sync_strategy,
            now_utc=now,
        )
    )
    if saved_run_res.is_err:
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=503,
            reason_code=saved_run_res.unwrap_err().code,
            now=now,
        )
        return Result.fail(saved_run_res.unwrap_err())
    saved_run = saved_run_res.unwrap()

    wf_res = await sync_orchestrator.trigger_connection_entity_sync(
        connection_id=entity.connection_id,
        connection_entity_id=entity.id,
        trigger_type=SyncTriggerType.WEBHOOK.value,
        correlation_id=correlation_id,
        sync_run_id=saved_run.id,
        raw_event_audit_id=saved_raw.id,
        sync_strategy=entity.sync_strategy.value,
    )
    if wf_res.is_err:
        wf_err = wf_res.unwrap_err()
        fail_run_res = await sync_run_repo.save_run(
            saved_run.mark_failed(
                error_detail=scrub_string_value(wf_err.message),
                completed_at_utc=now,
            )
        )
        if fail_run_res.is_err:
            fail_err = fail_run_res.unwrap_err()
            logger.error(
                "webhook_sync_run_failure_status_persist_failed",
                connection_id=entity.connection_id,
                entity_id=entity.id,
                sync_run_id=saved_run.id,
                raw_event_id=saved_raw.id,
                error_code=fail_err.code,
                error_message=scrub_string_value(fail_err.message),
            )
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=503,
            reason_code=wf_err.code,
            now=now,
        )
        return Result.fail(wf_err)
    workflow_id = wf_res.unwrap()
    upd_run_res = await sync_run_repo.save_run(replace(saved_run, temporal_workflow_id=workflow_id))
    if upd_run_res.is_err:
        upd_err = upd_run_res.unwrap_err()
        logger.error(
            "sync_run_workflow_link_failed",
            connection_id=entity.connection_id,
            entity_id=entity.id,
            sync_run_id=saved_run.id,
            workflow_id=workflow_id,
            raw_event_id=saved_raw.id,
            error_code=upd_err.code,
            error_message=scrub_string_value(upd_err.message),
        )
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=503,
            reason_code=upd_err.code,
            now=now,
        )
        return Result.fail(upd_err)

    return Result.ok(
        IngressAcceptedDto(
            raw_event_id=saved_raw.id,
            correlation_id=correlation_id,
            endpoint_slug=endpoint.endpoint_slug,
            event_name=event_name,
            payload_semantic=PayloadSemantic.DATA,
            dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
            target_ref=entity.id,
            sync_run_id=saved_run.id,
            workflow_id=workflow_id,
            records_accepted=len(records),
        )
    )
