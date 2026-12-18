"""HES Kafka callback stream correlation resolver for RemoteDisconnectBatchWorkflow."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

import structlog
from sqlalchemy.exc import SQLAlchemyError

from database import DatabaseError
from energy.entities.models import DeviceCommand, DeviceCommandBatch
from security import scrub_string_value
from seedwork import DomainError, JsonDict, Result, TransientError
from temporal import StreamCorrelationResolverPort, StreamSignalTarget

logger = structlog.get_logger(__name__)


class DeviceCommandCorrelationLookupPort(Protocol):
    """Minimal ISP Port required by DeviceCommandStreamCorrelationResolver."""

    async def get_command_by_id(self, command_id: str) -> DeviceCommand | None: ...

    async def get_command_by_hes_command_id(
        self, *, hes_vendor: str, hes_command_id: str
    ) -> DeviceCommand | None: ...

    async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None: ...

    async def save_commands(
        self, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommand, ...], DomainError]: ...


class DeviceCommandStreamCorrelationResolver(StreamCorrelationResolverPort):
    """Resolves inbound HES Kafka callback correlation keys to running command batch workflows."""

    def __init__(self, command_repo: DeviceCommandCorrelationLookupPort) -> None:
        self._command_repo = command_repo

    async def resolve_signal_target(
        self,
        *,
        correlation_key: str,
        payload: JsonDict,
    ) -> Result[StreamSignalTarget | None, DomainError]:
        try:
            cmd = await self._command_repo.get_command_by_id(correlation_key)
            if cmd is None:
                raw_vendor = payload.get("hes_vendor")
                raw_hes_cmd = payload.get("hes_command_id") or correlation_key
                if (
                    isinstance(raw_vendor, str)
                    and raw_vendor.strip()
                    and isinstance(raw_hes_cmd, str)
                    and raw_hes_cmd.strip()
                ):
                    cmd = await self._command_repo.get_command_by_hes_command_id(
                        hes_vendor=raw_vendor.strip(),
                        hes_command_id=raw_hes_cmd.strip(),
                    )
            if cmd is None:
                return Result.ok(None)
            batch = await self._command_repo.get_batch_by_id(cmd.batch_id)
            if batch is None or not batch.temporal_workflow_id:
                return Result.ok(None)
            return Result.ok(
                StreamSignalTarget(
                    workflow_id=batch.temporal_workflow_id,
                    record_id=cmd.id,
                    is_terminal=cmd.is_terminal or batch.is_terminal,
                )
            )
        except (DatabaseError, SQLAlchemyError, TimeoutError, ConnectionError, OSError) as exc:
            logger.exception(
                "stream_bridge_correlation_db_error",
                correlation_key=correlation_key,
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                TransientError(
                    code="STREAM_CORRELATION_DB_UNAVAILABLE",
                    message=f"Transient database error during signal correlation lookup: {exc}",
                    remediation_hint="Retry processing the Kafka batch after DB connectivity recovers.",
                )
            )

    async def record_late_signal(
        self,
        *,
        record_id: str,
        payload: JsonDict,
    ) -> Result[None, DomainError]:
        try:
            cmd = await self._command_repo.get_command_by_id(record_id)
            if cmd is None:
                return Result.ok(None)
            updated = cmd.record_late_callback(payload)
            save_res = await self._command_repo.save_commands((updated,))
            if save_res.is_err:
                err = save_res.unwrap_err()
                logger.error(
                    "stream_bridge_late_signal_persist_failed",
                    command_id=record_id,
                    error_code=err.code,
                    error=err.message,
                )
                return Result.fail(err)
            return Result.ok(None)
        except (DatabaseError, SQLAlchemyError, TimeoutError, ConnectionError, OSError) as exc:
            logger.exception(
                "stream_bridge_late_signal_db_error",
                command_id=record_id,
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                TransientError(
                    code="STREAM_LATE_SIGNAL_DB_UNAVAILABLE",
                    message=f"Transient database error persisting late callback audit: {exc}",
                    remediation_hint="Retry processing the Kafka batch after DB connectivity recovers.",
                )
            )


__all__ = [
    "DeviceCommandCorrelationLookupPort",
    "DeviceCommandStreamCorrelationResolver",
]
