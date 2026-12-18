"""Energy-vertical webhook SIGNAL_WORKFLOW command correlation & late-callback recorder."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Protocol

import structlog

from energy.entities.models import (
    DeviceCommand,
    DeviceCommandBatch,
)
from http_api import CommandCorrelationResolverPort, CommandSignalTarget
from seedwork import DomainError, JsonDict, Result

logger = structlog.get_logger(__name__)

_ACCOUNT_SIGNAL_NAMES: frozenset[str] = frozenset(
    {
        "payment_cleared",
        "payment_received",
        "account_payment_posted",
    }
)


class CommandCorrelationRepoPort(Protocol):
    """Minimal ISP port required by EnergyCommandCorrelationResolver."""

    async def get_command_by_id(self, command_id: str) -> DeviceCommand | None: ...

    async def get_command_by_hes_command_id(
        self, *, hes_vendor: str, hes_command_id: str
    ) -> DeviceCommand | None: ...

    async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None: ...

    async def get_batches_by_ids(
        self, batch_ids: Sequence[str]
    ) -> tuple[DeviceCommandBatch, ...]: ...

    async def list_active_commands_by_account(
        self, account_number: str
    ) -> tuple[DeviceCommand, ...]: ...

    async def save_commands(
        self, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommand, ...], DomainError]: ...


class EnergyCommandCorrelationResolver(CommandCorrelationResolverPort):
    """Resolves HES/CIS webhook callback correlation keys to DeviceCommandBatch workflows."""

    def __init__(self, *, command_repo: CommandCorrelationRepoPort) -> None:
        self._commands = command_repo

    async def resolve_signal_targets(
        self,
        *,
        endpoint_slug: str,
        bound_connection_id: str | None,
        bound_vendor: str | None,
        signal_name: str,
        correlation_value: str,
    ) -> CommandSignalTarget:
        hes_vendor_key = (
            bound_vendor.strip().lower()
            if bound_vendor and bound_vendor.strip()
            else endpoint_slug.strip().lower().replace("-", "_")
        )
        workflow_ids: list[str] = []
        matched_command_id: str | None = None

        cmd_by_id = await self._commands.get_command_by_id(correlation_value)
        if cmd_by_id is not None:
            if bound_connection_id is not None:
                if cmd_by_id.hes_connection_id != bound_connection_id:
                    cmd_by_id = None
            elif (cmd_by_id.hes_vendor or "").strip().lower() != hes_vendor_key:
                cmd_by_id = None
        if cmd_by_id is None:
            candidate = await self._commands.get_command_by_hes_command_id(
                hes_vendor=hes_vendor_key,
                hes_command_id=correlation_value,
            )
            if candidate is not None and (
                bound_connection_id is None or candidate.hes_connection_id == bound_connection_id
            ):
                cmd_by_id = candidate

        if cmd_by_id is not None:
            matched_command_id = cmd_by_id.id
            batch = await self._commands.get_batch_by_id(cmd_by_id.batch_id)
            if batch is not None and batch.temporal_workflow_id:
                workflow_ids.append(batch.temporal_workflow_id)
        elif signal_name.strip().lower() in _ACCOUNT_SIGNAL_NAMES:
            active_cmds = await self._commands.list_active_commands_by_account(correlation_value)
            unique_batch_ids = list(dict.fromkeys(c.batch_id for c in active_cmds))
            if unique_batch_ids:
                batches = await self._commands.get_batches_by_ids(unique_batch_ids)
                for batch in batches:
                    if (
                        batch.temporal_workflow_id
                        and batch.temporal_workflow_id not in workflow_ids
                    ):
                        workflow_ids.append(batch.temporal_workflow_id)

        return CommandSignalTarget(
            workflow_ids=tuple(workflow_ids),
            matched_command_id=matched_command_id,
        )

    async def record_late_callback(
        self,
        *,
        matched_command_id: str,
        raw_event_id: str,
        correlation_id: str,
        received_at_utc: datetime,
        bronze_uri: str | None,
        parsed_payload: JsonDict | None,
    ) -> Result[bool, DomainError]:
        late_cmd = await self._commands.get_command_by_id(matched_command_id)
        if late_cmd is None:
            return Result.ok(False)
        late_entry: JsonDict = {
            "raw_event_id": raw_event_id,
            "correlation_id": correlation_id,
            "received_at_utc": received_at_utc.isoformat(),
        }
        if bronze_uri is not None:
            late_entry["bronze_uri"] = bronze_uri
        else:
            late_entry["payload"] = dict(parsed_payload) if parsed_payload is not None else {}
        recorded_cmd = late_cmd.record_late_callback(late_entry)
        save_res = await self._commands.save_commands((recorded_cmd,))
        if save_res.is_err:
            save_err = save_res.unwrap_err()
            logger.error(
                "late_command_callback_persist_failed",
                command_id=matched_command_id,
                raw_event_id=raw_event_id,
                error_code=save_err.code,
            )
            return Result.fail(save_err)
        logger.info(
            "late_command_callback_audited",
            command_id=matched_command_id,
            raw_event_id=raw_event_id,
        )
        return Result.ok(True)
