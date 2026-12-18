"""Shared repository/callback support operations for remote disconnect stage handlers."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import datetime

import structlog

from audit import RawEventAudit, RawEventAuditRepositoryPort, RawEventStatus
from energy.entities.models import (
    CommandResponseMode,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandRepositoryPort,
    DisconnectPolicy,
    DisconnectPolicyRepositoryPort,
)
from energy.workflows.activities.remote_disconnect._common import (
    BATCH_PAGE_SIZE,
    MdmCallbackEventKind,
    is_retryable_delivery_error,
    raise_for_retryable_delivery_error,
)
from energy.workflows.gateways.ports import MdmCommandCallbackPort
from seedwork import DomainError, JsonDict, NotFoundError, Result, ValidationError
from storage.ports import ObjectStoragePort
from temporal import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)


class RemoteDisconnectSupport:
    """Shared I/O helpers for policy, batch, raw-event Claim-Check, and streaming callbacks."""

    def __init__(
        self,
        *,
        policy_repo: DisconnectPolicyRepositoryPort,
        command_repo: DeviceCommandRepositoryPort,
        raw_event_repo: RawEventAuditRepositoryPort,
        object_storage: ObjectStoragePort,
        mdm_callback_port: MdmCommandCallbackPort,
    ) -> None:
        self._policy_repo = policy_repo
        self._command_repo = command_repo
        self._raw_event_repo = raw_event_repo
        self._object_storage = object_storage
        self._mdm_callback_port = mdm_callback_port

    async def load_batch_or_raise(
        self,
        batch_id: str,
        *,
        remediation_hint: str,
    ) -> DeviceCommandBatch:
        batch = await self._command_repo.get_batch_by_id(batch_id)
        if batch is None:
            raise_temporal_for_domain_error(
                NotFoundError(
                    code="COMMAND_BATCH_NOT_FOUND",
                    message=f"DeviceCommandBatch '{batch_id}' not found.",
                    remediation_hint=remediation_hint,
                )
            )
        return batch

    async def load_active_policy(self, policy_key: str) -> DisconnectPolicy:
        clean_key = policy_key.strip().lower()
        existing = await self._policy_repo.get_policy(clean_key)
        if existing is None:
            raise_temporal_for_domain_error(
                NotFoundError(
                    code="DISCONNECT_POLICY_NOT_FOUND_OR_INACTIVE",
                    message=(
                        f"Active remote disconnect policy '{clean_key}' was not found or has "
                        "been deactivated."
                    ),
                    remediation_hint=(
                        "Create or re-activate the policy in Workflows -> Policies before "
                        "retrying this batch."
                    ),
                )
            )
        return existing

    async def load_all_batch_commands(self, batch_id: str) -> list[DeviceCommand]:
        collected: list[DeviceCommand] = []
        offset = 0
        while True:
            page = await self._command_repo.list_commands_by_batch(
                batch_id,
                limit=BATCH_PAGE_SIZE,
                offset=offset,
            )
            collected.extend(page)
            if len(page) < BATCH_PAGE_SIZE:
                break
            offset += len(page)
        return collected

    async def load_raw_event_with_payload(
        self,
        *,
        raw_event_id: str,
        bronze_uri: str | None,
    ) -> Result[tuple[RawEventAudit | None, JsonDict], DomainError]:
        """Load the optional RawEventAudit row and its parsed JSON object in a single DB lookup."""
        resolved_uri = bronze_uri
        raw_event: RawEventAudit | None = None
        if raw_event_id.strip():
            raw_event = await self._raw_event_repo.get_by_id(raw_event_id)
            if raw_event is not None:
                if raw_event.request_payload_json is not None:
                    return Result.ok((raw_event, dict(raw_event.request_payload_json)))
                if raw_event.bronze_uri:
                    resolved_uri = raw_event.bronze_uri
            elif not resolved_uri:
                return Result.fail(
                    NotFoundError(
                        code="RAW_EVENT_NOT_FOUND",
                        message=f"RawEventAudit '{raw_event_id}' was not found.",
                        remediation_hint="Ensure inbound event is persisted prior to workflow dispatch.",
                    )
                )

        if not resolved_uri:
            return Result.fail(
                ValidationError(
                    code="MISSING_RAW_EVENT_PAYLOAD",
                    message="Neither inline request_payload_json nor bronze_uri is available.",
                    remediation_hint="Provide a persisted raw_event_id or bronze_uri Claim-Check.",
                )
            )
        bytes_res = await self._object_storage.get_bytes(resolved_uri)
        if bytes_res.is_err:
            return Result.fail(bytes_res.unwrap_err())
        try:
            parsed: object = json.loads(bytes_res.unwrap().decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_RAW_EVENT_JSON",
                    message=f"Inbound payload at '{resolved_uri}' is not valid JSON: {exc}",
                    remediation_hint="Inspect the raw Bronze object for malformed JSON.",
                )
            )
        if not isinstance(parsed, dict):
            return Result.fail(
                ValidationError(
                    code="INVALID_RAW_EVENT_SHAPE",
                    message="Inbound command payload root must be a JSON object.",
                    remediation_hint="Send a JSON object containing command batch fields.",
                )
            )
        return Result.ok((raw_event, {str(k): v for k, v in parsed.items()}))

    async def load_raw_event_json(
        self,
        *,
        raw_event_id: str,
        bronze_uri: str | None,
    ) -> Result[JsonDict, DomainError]:
        loaded = await self.load_raw_event_with_payload(
            raw_event_id=raw_event_id,
            bronze_uri=bronze_uri,
        )
        if loaded.is_err:
            return Result.fail(loaded.unwrap_err())
        _raw_event, payload = loaded.unwrap()
        return Result.ok(payload)

    async def mark_raw_event_normalized(self, raw_event_id: str | None, now_utc: datetime) -> None:
        if not raw_event_id or not raw_event_id.strip():
            return
        raw_event = await self._raw_event_repo.get_by_id(raw_event_id)
        if raw_event is None or raw_event.status is RawEventStatus.NORMALIZED:
            return
        processed_at = max(now_utc, raw_event.received_at_utc)
        norm_res = raw_event.mark_normalized(processed_at_utc=processed_at)
        if norm_res.is_err:
            err = norm_res.unwrap_err()
            logger.error(
                "disconnect_raw_event_normalize_transition_failed",
                raw_event_id=raw_event_id,
                current_status=raw_event.status.value,
                error_code=err.code,
                error=err.message,
            )
            return
        save_res = await self._raw_event_repo.save(norm_res.unwrap())
        if save_res.is_err:
            logger.error(
                "disconnect_raw_event_normalize_save_failed",
                raw_event_id=raw_event_id,
                error=save_res.unwrap_err().message,
            )

    async def deliver_streaming_command_callback(
        self,
        *,
        batch: DeviceCommandBatch,
        cmd: DeviceCommand,
        correlation_id: str,
    ) -> DeviceCommand:
        if batch.response_mode is not CommandResponseMode.STREAMING:
            return cmd
        if cmd.mdm_callback_delivery_id is not None:
            return cmd
        cb_res = await self._mdm_callback_port.deliver_command_callback(
            batch=batch,
            commands=(cmd,),
            event_kind=MdmCallbackEventKind.COMMAND_RESULT.value,
            idempotency_key=f"mdm-cb:{batch.id}:{cmd.id}",
            correlation_id=correlation_id,
        )
        if cb_res.is_err:
            err = cb_res.unwrap_err()
            if is_retryable_delivery_error(err):
                raise_for_retryable_delivery_error(err)
            logger.error(
                "disconnect_streaming_callback_failed",
                batch_id=batch.id,
                command_id=cmd.id,
                error_code=err.code,
                error=err.message,
            )
            return cmd
        receipt = cb_res.unwrap()
        updated = replace(cmd, mdm_callback_delivery_id=receipt.delivery_ledger_id)
        save_res = await self._command_repo.save_commands((updated,))
        if save_res.is_err:
            raise_temporal_for_domain_error(save_res.unwrap_err())
        saved_cmds = save_res.unwrap()
        return saved_cmds[0] if saved_cmds else updated
