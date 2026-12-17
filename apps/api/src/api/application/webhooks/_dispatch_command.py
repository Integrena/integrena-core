"""COMMAND route dispatcher (START_WORKFLOW + SIGNAL_WORKFLOW / callback correlation)."""

from __future__ import annotations

import hashlib
from datetime import datetime

import structlog

from api.application.webhooks._shared import extract_dotted_value, mark_raw_event_failed
from api.application.webhooks.responses import IngressAcceptedDto
from api.ports import IngressTemporalDispatcherPort
from audit import RawEventAudit, RawEventAuditRepositoryPort
from connections import ConnectionRepositoryPort
from energy_canonical import DeviceCommandRepositoryPort
from seedwork import DomainError, JsonDict, NotFoundError, Result, TransientError, ValidationError
from webhooks import PayloadSemantic, WebhookDispatchMode, WebhookEndpoint, WebhookEventRoute

logger = structlog.get_logger(__name__)

_ACCOUNT_SIGNAL_NAMES: frozenset[str] = frozenset(
    {
        "payment_cleared",
        "payment_received",
        "account_payment_posted",
    }
)


async def dispatch_command_route(
    *,
    raw_event_repo: RawEventAuditRepositoryPort | None,
    connection_repo: ConnectionRepositoryPort | None,
    ingress_dispatcher: IngressTemporalDispatcherPort | None,
    device_command_repo: DeviceCommandRepositoryPort | None,
    allowed_command_workflows: frozenset[str],
    endpoint: WebhookEndpoint,
    route: WebhookEventRoute,
    parsed_dict: JsonDict | None,
    saved_raw: RawEventAudit,
    correlation_id: str,
    event_name: str | None,
    payload_digest: str,
    now: datetime,
) -> Result[IngressAcceptedDto, DomainError]:
    """Dispatch verified COMMAND webhooks to allowlisted workflows or correlated signals."""
    if ingress_dispatcher is None:
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=503,
            reason_code="COMMAND_DISPATCHER_UNAVAILABLE",
            now=now,
        )
        return Result.fail(
            TransientError(
                code="COMMAND_DISPATCHER_UNAVAILABLE",
                message="IngressTemporalDispatcherPort is not wired for COMMAND routes.",
                remediation_hint="Wire ingress_dispatcher on ApiRuntime.",
            )
        )

    if route.dispatch_mode is WebhookDispatchMode.START_WORKFLOW:
        if route.target_ref.strip() not in allowed_command_workflows:
            await mark_raw_event_failed(
                raw_event_repo,
                saved_raw,
                http_status_code=422,
                reason_code="WORKFLOW_NOT_WEBHOOK_TRIGGERABLE",
                now=now,
            )
            return Result.fail(
                ValidationError(
                    code="WORKFLOW_NOT_WEBHOOK_TRIGGERABLE",
                    message=f"Workflow '{route.target_ref}' is not allowlisted for webhook dispatch.",
                    remediation_hint="Target an allowlisted business command workflow.",
                )
            )
        ext_batch_id = extract_dotted_value(
            parsed_dict, "external_batch_id"
        ) or extract_dotted_value(parsed_dict, "batch_id")
        batch_scope_key = ext_batch_id if ext_batch_id else payload_digest
        scoped_hash = hashlib.sha256(f"{route.id}:{batch_scope_key}".encode()).hexdigest()[:32]
        wf_id = f"cmd:{endpoint.endpoint_slug}:{scoped_hash}"
        claim_check_payload: JsonDict = {
            "raw_event_id": saved_raw.id,
            "correlation_id": correlation_id,
            "endpoint_slug": endpoint.endpoint_slug,
            "event_name": event_name or route.event_pattern,
            "bronze_uri": saved_raw.bronze_uri,
        }
        extracted_policy_key = extract_dotted_value(parsed_dict, "policy_key")
        if extracted_policy_key:
            claim_check_payload["policy_key"] = extracted_policy_key
        start_res = await ingress_dispatcher.start_command_workflow(
            workflow_type=route.target_ref,
            workflow_id=wf_id,
            payload=claim_check_payload,
        )
        if start_res.is_err:
            start_err = start_res.unwrap_err()
            await mark_raw_event_failed(
                raw_event_repo,
                saved_raw,
                http_status_code=503,
                reason_code=start_err.code,
                now=now,
            )
            return Result.fail(start_err)
        return Result.ok(
            IngressAcceptedDto(
                raw_event_id=saved_raw.id,
                correlation_id=correlation_id,
                endpoint_slug=endpoint.endpoint_slug,
                event_name=event_name,
                payload_semantic=PayloadSemantic.COMMAND,
                dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
                target_ref=route.target_ref,
                workflow_id=start_res.unwrap(),
                records_accepted=1,
            )
        )

    if route.dispatch_mode is not WebhookDispatchMode.SIGNAL_WORKFLOW:
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=422,
            reason_code="INVALID_COMMAND_ROUTE_DISPATCH",
            now=now,
        )
        return Result.fail(
            ValidationError(
                code="INVALID_COMMAND_ROUTE_DISPATCH",
                message=(
                    f"Dispatch mode '{route.dispatch_mode.value}' is not supported for COMMAND "
                    f"route '{route.id}'."
                ),
                remediation_hint="Use START_WORKFLOW or SIGNAL_WORKFLOW for COMMAND routes.",
            )
        )

    # SIGNAL_WORKFLOW
    corr_value = extract_dotted_value(parsed_dict, route.correlation_key_path)
    if corr_value is None:
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=422,
            reason_code="MISSING_SIGNAL_CORRELATION_KEY",
            now=now,
        )
        return Result.fail(
            ValidationError(
                code="MISSING_SIGNAL_CORRELATION_KEY",
                message=(
                    f"Payload is missing required correlation_key_path "
                    f"'{route.correlation_key_path}'."
                ),
                remediation_hint="Include the configured correlation field in the callback JSON body.",
            )
        )

    hes_vendor_key = endpoint.endpoint_slug.replace("-", "_")
    if endpoint.bound_connection_id is not None and connection_repo is not None:
        bound_conn = await connection_repo.get_by_id(endpoint.bound_connection_id)
        if bound_conn is not None and bound_conn.vendor.strip():
            hes_vendor_key = bound_conn.vendor.strip().lower()

    target_workflows: list[str] = []
    matched_command_id: str | None = None
    if device_command_repo is not None:
        cmd_by_id = await device_command_repo.get_command_by_id(corr_value)
        if cmd_by_id is not None:
            if endpoint.bound_connection_id is not None:
                if cmd_by_id.hes_connection_id != endpoint.bound_connection_id:
                    cmd_by_id = None
            elif cmd_by_id.hes_vendor != hes_vendor_key:
                cmd_by_id = None
        if cmd_by_id is None:
            candidate = await device_command_repo.get_command_by_hes_command_id(
                hes_vendor=hes_vendor_key,
                hes_command_id=corr_value,
            )
            if candidate is not None and (
                endpoint.bound_connection_id is None
                or candidate.hes_connection_id == endpoint.bound_connection_id
            ):
                cmd_by_id = candidate
        if cmd_by_id is not None:
            matched_command_id = cmd_by_id.id
            batch = await device_command_repo.get_batch_by_id(cmd_by_id.batch_id)
            if batch is not None and batch.temporal_workflow_id:
                target_workflows.append(batch.temporal_workflow_id)
        elif route.target_ref.strip().lower() in _ACCOUNT_SIGNAL_NAMES:
            active_cmds = await device_command_repo.list_active_commands_by_account(corr_value)
            unique_batch_ids = list(dict.fromkeys(c.batch_id for c in active_cmds))
            if unique_batch_ids:
                batches = await device_command_repo.get_batches_by_ids(unique_batch_ids)
                for batch in batches:
                    if batch.temporal_workflow_id:
                        target_workflows.append(batch.temporal_workflow_id)

    if not target_workflows and matched_command_id is None:
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=404,
            reason_code="SIGNAL_TARGET_NOT_FOUND",
            now=now,
        )
        return Result.fail(
            NotFoundError(
                code="SIGNAL_TARGET_NOT_FOUND",
                message=(
                    f"No active command or workflow matched correlation key '{corr_value}' "
                    f"for endpoint '{endpoint.endpoint_slug}'."
                ),
                remediation_hint="Verify the callback correlation key matches a dispatched command or account.",
            )
        )

    signal_payload: JsonDict = {
        "raw_event_id": saved_raw.id,
        "correlation_id": correlation_id,
        "correlation_key": corr_value,
        "endpoint_slug": endpoint.endpoint_slug,
        "event_name": event_name or route.event_pattern,
    }
    if saved_raw.bronze_uri is not None:
        signal_payload["bronze_uri"] = saved_raw.bronze_uri

    delivered_any = False
    first_wf_id: str | None = target_workflows[0] if target_workflows else None
    for wf_id in target_workflows:
        sig_res = await ingress_dispatcher.signal_command_workflow(
            workflow_id=wf_id,
            signal_name=route.target_ref,
            payload=signal_payload,
        )
        if sig_res.is_err:
            sig_err = sig_res.unwrap_err()
            await mark_raw_event_failed(
                raw_event_repo,
                saved_raw,
                http_status_code=503,
                reason_code=sig_err.code,
                now=now,
            )
            return Result.fail(sig_err)
        if sig_res.unwrap():
            delivered_any = True

    late_recorded = False
    if not delivered_any and matched_command_id is not None and device_command_repo is not None:
        late_cmd = await device_command_repo.get_command_by_id(matched_command_id)
        if late_cmd is not None:
            late_entry: JsonDict = {
                "raw_event_id": saved_raw.id,
                "correlation_id": correlation_id,
                "received_at_utc": saved_raw.received_at_utc.isoformat(),
            }
            if saved_raw.bronze_uri is not None:
                late_entry["bronze_uri"] = saved_raw.bronze_uri
            else:
                late_entry["payload"] = dict(parsed_dict) if parsed_dict is not None else {}
            recorded_cmd = late_cmd.record_late_callback(late_entry)
            save_late_res = await device_command_repo.save_commands((recorded_cmd,))
            if save_late_res.is_err:
                save_err = save_late_res.unwrap_err()
                logger.error(
                    "late_command_callback_persist_failed",
                    command_id=matched_command_id,
                    endpoint_slug=endpoint.endpoint_slug,
                    raw_event_id=saved_raw.id,
                    error_code=save_err.code,
                )
                await mark_raw_event_failed(
                    raw_event_repo,
                    saved_raw,
                    http_status_code=503,
                    reason_code=save_err.code,
                    now=now,
                )
                return Result.fail(save_err)
            late_recorded = True
            logger.info(
                "late_command_callback_audited",
                command_id=matched_command_id,
                endpoint_slug=endpoint.endpoint_slug,
                raw_event_id=saved_raw.id,
            )

    return Result.ok(
        IngressAcceptedDto(
            raw_event_id=saved_raw.id,
            correlation_id=correlation_id,
            endpoint_slug=endpoint.endpoint_slug,
            event_name=event_name,
            payload_semantic=PayloadSemantic.COMMAND,
            dispatch_mode=WebhookDispatchMode.SIGNAL_WORKFLOW,
            target_ref=route.target_ref,
            workflow_id=first_wf_id,
            records_accepted=1,
            late_callback_recorded=late_recorded,
        )
    )
