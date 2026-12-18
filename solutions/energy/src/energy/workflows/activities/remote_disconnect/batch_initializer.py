"""Stage 1 handler: idempotent DeviceCommandBatch & DeviceCommand materialization."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta

import structlog

from energy.entities.models import (
    CommandTransport,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandRepositoryPort,
)
from energy.workflows.activities.remote_disconnect._common import (
    ensure_utc,
    heartbeat_if_active,
    parse_command_transport,
    parse_command_type,
    parse_optional_iso_utc,
    parse_response_mode,
)
from energy.workflows.activities.remote_disconnect._support import RemoteDisconnectSupport
from energy.workflows.contracts import InitializeBatchRequestDto, InitializeBatchResultDto
from seedwork import ConflictError, ValidationError
from temporal import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)

_DEFAULT_MDM_SOURCE_SYSTEM = "oracle_mdm"


def _build_batch_commands(
    *,
    batch_id: str,
    external_batch_id: str,
    raw_items: Sequence[object],
    default_expires_at_utc: datetime,
    now_utc: datetime,
) -> list[DeviceCommand]:
    commands: list[DeviceCommand] = []
    seen_ext_ids: set[str] = set()
    for idx, item in enumerate(raw_items):
        if idx % 500 == 0:
            heartbeat_if_active(("init", idx))
        if not isinstance(item, dict):
            raise_temporal_for_domain_error(
                ValidationError(
                    code="INVALID_COMMAND_ITEM",
                    message=f"Command item at index {idx} must be a JSON object.",
                    remediation_hint="Ensure every command item has meter_serial.",
                )
            )
        raw_serial = item.get("meter_serial")
        if not isinstance(raw_serial, str) or not raw_serial.strip():
            raise_temporal_for_domain_error(
                ValidationError(
                    code="MISSING_METER_SERIAL",
                    message=f"Command item at index {idx} is missing non-empty 'meter_serial'.",
                    remediation_hint="Include 'meter_serial' on every command entry.",
                )
            )
        meter_serial = raw_serial.strip()
        raw_ext_cmd = item.get("external_command_id") or item.get("command_id")
        ext_cmd_id = (
            raw_ext_cmd.strip()
            if isinstance(raw_ext_cmd, str) and raw_ext_cmd.strip()
            else f"{external_batch_id}:{idx}:{meter_serial}"
        )
        if ext_cmd_id in seen_ext_ids:
            ext_cmd_id = f"{ext_cmd_id}:{idx}"
        seen_ext_ids.add(ext_cmd_id)

        raw_sp = item.get("service_point_code")
        raw_acct = item.get("account_number")
        item_exp = parse_optional_iso_utc(item.get("expires_at_utc"))
        cmd_exp = (
            item_exp if (item_exp is not None and item_exp > now_utc) else default_expires_at_utc
        )

        cmd_res = DeviceCommand.create(
            batch_id=batch_id,
            external_command_id=ext_cmd_id,
            meter_serial=meter_serial,
            service_point_code=raw_sp.strip() if isinstance(raw_sp, str) else None,
            account_number=raw_acct.strip() if isinstance(raw_acct, str) else None,
            expires_at_utc=cmd_exp,
        )
        if cmd_res.is_err:
            raise_temporal_for_domain_error(cmd_res.unwrap_err())
        commands.append(cmd_res.unwrap())
    return commands


class BatchInitializer:
    """Materializes a durable DeviceCommandBatch and per-meter DeviceCommands idempotently."""

    def __init__(
        self,
        *,
        support: RemoteDisconnectSupport,
        command_repo: DeviceCommandRepositoryPort,
    ) -> None:
        self._support = support
        self._command_repo = command_repo

    async def execute(self, req: InitializeBatchRequestDto) -> InitializeBatchResultDto:
        now_utc = ensure_utc(req.now_utc)

        # Idempotent replay guard: check by Temporal workflow_id first.
        existing = await self._command_repo.get_batch_by_workflow_id(req.workflow_id)
        if existing is not None:
            return InitializeBatchResultDto(
                batch_id=existing.id,
                external_batch_id=existing.external_batch_id,
                total_count=existing.total_count,
                expires_at_utc=existing.expires_at_utc,
                policy_key=existing.policy_key,
                already_terminal=existing.is_terminal,
            )

        loaded_res = await self._support.load_raw_event_with_payload(
            raw_event_id=req.raw_event_id,
            bronze_uri=req.bronze_uri,
        )
        if loaded_res.is_err:
            raise_temporal_for_domain_error(loaded_res.unwrap_err())
        raw_event, payload = loaded_res.unwrap()

        raw_payload_policy_key = payload.get("policy_key")
        effective_policy_key = (
            raw_payload_policy_key.strip().lower()
            if isinstance(raw_payload_policy_key, str) and raw_payload_policy_key.strip()
            else req.policy_key.strip().lower()
        )
        policy = await self._support.load_active_policy(effective_policy_key)

        raw_ext_batch = payload.get("batch_id") or payload.get("external_batch_id")
        external_batch_id = (
            raw_ext_batch.strip()
            if isinstance(raw_ext_batch, str) and raw_ext_batch.strip()
            else req.correlation_id.strip() or req.workflow_id
        )
        raw_source = payload.get("source_system")
        source_system = (
            raw_source.strip().lower()
            if isinstance(raw_source, str) and raw_source.strip()
            else (
                raw_event.source_system.strip().lower()
                if raw_event is not None and raw_event.source_system.strip()
                else (req.endpoint_slug.strip().lower() or _DEFAULT_MDM_SOURCE_SYSTEM)
            )
        )

        existing_by_ext = await self._command_repo.get_batch_by_external_id(
            source_system=source_system,
            external_batch_id=external_batch_id,
        )
        if existing_by_ext is not None:
            if (
                existing_by_ext.temporal_workflow_id is not None
                and existing_by_ext.temporal_workflow_id != req.workflow_id
            ):
                raise_temporal_for_domain_error(
                    ConflictError(
                        code="DUPLICATE_EXTERNAL_BATCH_ACTIVE",
                        message=(
                            f"Batch '{external_batch_id}' for '{source_system}' is already owned "
                            f"by workflow '{existing_by_ext.temporal_workflow_id}'."
                        ),
                        remediation_hint=(
                            "Track or signal the existing workflow instead of starting a duplicate."
                        ),
                    )
                )
            return InitializeBatchResultDto(
                batch_id=existing_by_ext.id,
                external_batch_id=existing_by_ext.external_batch_id,
                total_count=existing_by_ext.total_count,
                expires_at_utc=existing_by_ext.expires_at_utc,
                policy_key=existing_by_ext.policy_key,
                already_terminal=existing_by_ext.is_terminal,
            )

        raw_items = payload.get("commands")
        if raw_items is None:
            raw_items = payload.get("meters")
        if not isinstance(raw_items, list) or not raw_items:
            raise_temporal_for_domain_error(
                ValidationError(
                    code="EMPTY_DISCONNECT_COMMANDS",
                    message=(
                        "Inbound disconnect batch payload must include a non-empty 'commands' or "
                        "'meters' array."
                    ),
                    remediation_hint="Supply at least one meter entry with 'meter_serial'.",
                )
            )

        source_transport = parse_command_transport(
            payload.get("source_transport") or req.source_transport,
            CommandTransport.WEBHOOK,
        )
        callback_transport = parse_command_transport(
            payload.get("callback_transport"),
            source_transport,
        )
        raw_cb_target = (
            payload.get("callback_target")
            or payload.get("callback_url")
            or payload.get("callback_topic")
        )
        callback_target = (
            raw_cb_target.strip()
            if isinstance(raw_cb_target, str) and raw_cb_target.strip()
            else None
        )
        parsed_expires = parse_optional_iso_utc(payload.get("expires_at_utc"))
        expires_at_utc = (
            parsed_expires
            if parsed_expires is not None and parsed_expires > now_utc
            else now_utc + timedelta(minutes=policy.default_command_ttl_minutes)
        )

        batch_res = DeviceCommandBatch.create(
            external_batch_id=external_batch_id,
            source_system=source_system,
            source_transport=source_transport,
            command_type=parse_command_type(payload.get("command_type")),
            response_mode=parse_response_mode(payload.get("response_mode")),
            callback_transport=callback_transport,
            callback_target=callback_target,
            expires_at_utc=expires_at_utc,
            policy_key=policy.policy_key,
            total_count=len(raw_items),
            temporal_workflow_id=req.workflow_id,
            raw_event_id=raw_event.id if raw_event is not None else None,
            now_utc=now_utc,
        )
        if batch_res.is_err:
            raise_temporal_for_domain_error(batch_res.unwrap_err())
        batch = batch_res.unwrap()

        commands = _build_batch_commands(
            batch_id=batch.id,
            external_batch_id=external_batch_id,
            raw_items=raw_items,
            default_expires_at_utc=expires_at_utc,
            now_utc=now_utc,
        )
        create_res = await self._command_repo.create_batch_with_commands(batch, commands)
        if create_res.is_err:
            raise_temporal_for_domain_error(create_res.unwrap_err())
        persisted_batch, _persisted_cmds = create_res.unwrap()

        logger.info(
            "disconnect_batch_initialized",
            batch_id=persisted_batch.id,
            external_batch_id=persisted_batch.external_batch_id,
            source_system=persisted_batch.source_system,
            policy_key=persisted_batch.policy_key,
            total_count=persisted_batch.total_count,
            response_mode=persisted_batch.response_mode.value,
            callback_transport=persisted_batch.callback_transport.value,
        )
        return InitializeBatchResultDto(
            batch_id=persisted_batch.id,
            external_batch_id=persisted_batch.external_batch_id,
            total_count=persisted_batch.total_count,
            expires_at_utc=persisted_batch.expires_at_utc,
            policy_key=persisted_batch.policy_key,
            already_terminal=persisted_batch.is_terminal,
        )
