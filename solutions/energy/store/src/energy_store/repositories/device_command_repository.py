"""Explicit SQLAlchemy Data Mapper repository for DeviceCommandBatches & DeviceCommands."""

from __future__ import annotations

from collections.abc import Sequence

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DatabaseError, DuplicateEntityError, ForeignKeyViolationError
from database.interceptors import intercept_db_errors
from energy_canonical import (
    TERMINAL_DEVICE_COMMAND_BATCH_STATUSES,
    TERMINAL_DEVICE_COMMAND_STATUSES,
    CommandResponseMode,
    CommandTransport,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandBatchStatus,
    DeviceCommandRepositoryPort,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    HesDispatchMode,
)
from energy_store.models import DeviceCommandBatchRecord, DeviceCommandRecord
from seedwork import ConflictError, DomainError, NotFoundError, Result, ValidationError

_COMMAND_QUERY_CHUNK_SIZE: int = 5000

_NON_TERMINAL_CMD_STATUSES: tuple[str, ...] = (
    DeviceCommandStatus.PENDING.value,
    DeviceCommandStatus.WAITING_WINDOW.value,
    DeviceCommandStatus.DISPATCHED_ASYNC.value,
)


def device_command_batch_to_domain(record: DeviceCommandBatchRecord) -> DeviceCommandBatch:
    return DeviceCommandBatch(
        id=record.id,
        external_batch_id=record.external_batch_id,
        source_system=record.source_system,
        source_transport=CommandTransport(record.source_transport),
        command_type=DeviceCommandType(record.command_type),
        response_mode=CommandResponseMode(record.response_mode),
        callback_transport=CommandTransport(record.callback_transport),
        callback_target=record.callback_target,
        status=DeviceCommandBatchStatus(record.status),
        temporal_workflow_id=record.temporal_workflow_id,
        raw_event_id=record.raw_event_id,
        expires_at_utc=record.expires_at_utc,
        total_count=record.total_count,
        succeeded_count=record.succeeded_count,
        failed_count=record.failed_count,
        skipped_count=record.skipped_count,
        blocked_count=record.blocked_count,
        expired_count=record.expired_count,
        created_at_utc=record.created_at_utc,
        completed_at_utc=record.completed_at_utc,
    )


def device_command_batch_to_record(batch: DeviceCommandBatch) -> DeviceCommandBatchRecord:
    return DeviceCommandBatchRecord(
        id=batch.id,
        external_batch_id=batch.external_batch_id,
        source_system=batch.source_system,
        source_transport=batch.source_transport.value,
        command_type=batch.command_type.value,
        response_mode=batch.response_mode.value,
        callback_transport=batch.callback_transport.value,
        callback_target=batch.callback_target,
        status=batch.status.value,
        temporal_workflow_id=batch.temporal_workflow_id,
        raw_event_id=batch.raw_event_id,
        expires_at_utc=batch.expires_at_utc,
        total_count=batch.total_count,
        succeeded_count=batch.succeeded_count,
        failed_count=batch.failed_count,
        skipped_count=batch.skipped_count,
        blocked_count=batch.blocked_count,
        expired_count=batch.expired_count,
        created_at_utc=batch.created_at_utc,
        completed_at_utc=batch.completed_at_utc,
    )


def device_command_to_domain(record: DeviceCommandRecord) -> DeviceCommand:
    return DeviceCommand(
        id=record.id,
        batch_id=record.batch_id,
        external_command_id=record.external_command_id,
        meter_serial=record.meter_serial,
        service_point_code=record.service_point_code,
        account_number=record.account_number,
        hes_vendor=record.hes_vendor,
        hes_connection_id=record.hes_connection_id,
        hes_transport=(
            CommandTransport(record.hes_transport) if record.hes_transport is not None else None
        ),
        hes_device_id=record.hes_device_id,
        hes_command_id=record.hes_command_id,
        hes_dispatch_mode=(
            HesDispatchMode(record.hes_dispatch_mode)
            if record.hes_dispatch_mode is not None
            else None
        ),
        status=DeviceCommandStatus(record.status),
        outcome_reason_code=(
            DisconnectReasonCode(record.outcome_reason_code)
            if record.outcome_reason_code is not None
            else None
        ),
        outcome_detail=record.outcome_detail,
        rule_evaluation_json=dict(record.rule_evaluation_json),
        late_callback_json=(
            dict(record.late_callback_json) if record.late_callback_json is not None else None
        ),
        hes_delivery_ledger_id=record.hes_delivery_ledger_id,
        mdm_callback_delivery_id=record.mdm_callback_delivery_id,
        dispatched_at_utc=record.dispatched_at_utc,
        expires_at_utc=record.expires_at_utc,
        completed_at_utc=record.completed_at_utc,
    )


def device_command_to_record(cmd: DeviceCommand) -> DeviceCommandRecord:
    return DeviceCommandRecord(
        id=cmd.id,
        batch_id=cmd.batch_id,
        external_command_id=cmd.external_command_id,
        meter_serial=cmd.meter_serial,
        service_point_code=cmd.service_point_code,
        account_number=cmd.account_number,
        hes_vendor=cmd.hes_vendor,
        hes_connection_id=cmd.hes_connection_id,
        hes_transport=cmd.hes_transport.value if cmd.hes_transport is not None else None,
        hes_device_id=cmd.hes_device_id,
        hes_command_id=cmd.hes_command_id,
        hes_dispatch_mode=(
            cmd.hes_dispatch_mode.value if cmd.hes_dispatch_mode is not None else None
        ),
        status=cmd.status.value,
        outcome_reason_code=(
            cmd.outcome_reason_code.value if cmd.outcome_reason_code is not None else None
        ),
        outcome_detail=cmd.outcome_detail,
        rule_evaluation_json=dict(cmd.rule_evaluation_json),
        late_callback_json=(
            dict(cmd.late_callback_json) if cmd.late_callback_json is not None else None
        ),
        hes_delivery_ledger_id=cmd.hes_delivery_ledger_id,
        mdm_callback_delivery_id=cmd.mdm_callback_delivery_id,
        dispatched_at_utc=cmd.dispatched_at_utc,
        expires_at_utc=cmd.expires_at_utc,
        completed_at_utc=cmd.completed_at_utc,
    )


def _apply_command_updates(existing: DeviceCommandRecord, cmd: DeviceCommand) -> None:
    existing.service_point_code = cmd.service_point_code
    existing.account_number = cmd.account_number
    existing.hes_vendor = cmd.hes_vendor
    existing.hes_connection_id = cmd.hes_connection_id
    existing.hes_transport = cmd.hes_transport.value if cmd.hes_transport is not None else None
    existing.hes_device_id = cmd.hes_device_id
    existing.hes_command_id = cmd.hes_command_id
    existing.hes_dispatch_mode = (
        cmd.hes_dispatch_mode.value if cmd.hes_dispatch_mode is not None else None
    )
    existing.status = cmd.status.value
    existing.outcome_reason_code = (
        cmd.outcome_reason_code.value if cmd.outcome_reason_code is not None else None
    )
    existing.outcome_detail = cmd.outcome_detail
    existing.rule_evaluation_json = dict(cmd.rule_evaluation_json)
    existing.late_callback_json = (
        dict(cmd.late_callback_json) if cmd.late_callback_json is not None else None
    )
    existing.hes_delivery_ledger_id = cmd.hes_delivery_ledger_id
    existing.mdm_callback_delivery_id = cmd.mdm_callback_delivery_id
    existing.dispatched_at_utc = cmd.dispatched_at_utc
    existing.expires_at_utc = cmd.expires_at_utc
    existing.completed_at_utc = cmd.completed_at_utc


class SqlAlchemyDeviceCommandRepository(DeviceCommandRepositoryPort):
    """PostgreSQL SQLAlchemy adapter for durable DeviceCommandBatches & DeviceCommands."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None:
        record = await self._session.get(DeviceCommandBatchRecord, batch_id.strip())
        return None if record is None else device_command_batch_to_domain(record)

    async def get_batches_by_ids(self, batch_ids: Sequence[str]) -> tuple[DeviceCommandBatch, ...]:
        cleaned = list(dict.fromkeys(b.strip() for b in batch_ids if b.strip()))
        if not cleaned:
            return ()
        rows = (
            (
                await self._session.execute(
                    select(DeviceCommandBatchRecord).where(DeviceCommandBatchRecord.id.in_(cleaned))
                )
            )
            .scalars()
            .all()
        )
        return tuple(device_command_batch_to_domain(r) for r in rows)

    async def get_batch_by_external_id(
        self, *, source_system: str, external_batch_id: str
    ) -> DeviceCommandBatch | None:
        stmt = select(DeviceCommandBatchRecord).where(
            DeviceCommandBatchRecord.source_system == source_system.strip().lower(),
            DeviceCommandBatchRecord.external_batch_id == external_batch_id.strip(),
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else device_command_batch_to_domain(record)

    async def get_batch_by_workflow_id(
        self, temporal_workflow_id: str
    ) -> DeviceCommandBatch | None:
        stmt = select(DeviceCommandBatchRecord).where(
            DeviceCommandBatchRecord.temporal_workflow_id == temporal_workflow_id.strip()
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else device_command_batch_to_domain(record)

    async def save_batch(
        self, batch: DeviceCommandBatch
    ) -> Result[DeviceCommandBatch, DomainError]:
        existing = (
            await self._session.execute(
                select(DeviceCommandBatchRecord)
                .where(DeviceCommandBatchRecord.id == batch.id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        ).scalar_one_or_none()
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                if existing is None:
                    record = device_command_batch_to_record(batch)
                    self._session.add(record)
                    await self._session.flush()
                    return Result.ok(device_command_batch_to_domain(record))
                existing_status = DeviceCommandBatchStatus(existing.status)
                if existing.total_count != batch.total_count:
                    return Result.fail(
                        ConflictError(
                            code="COMMAND_BATCH_TOTAL_IMMUTABLE",
                            message=f"DeviceCommandBatch '{batch.id}' total_count cannot be mutated.",
                            remediation_hint="Create a new command batch rather than changing total_count.",
                        )
                    )
                if existing_status in TERMINAL_DEVICE_COMMAND_BATCH_STATUSES and (
                    batch.status is not existing_status
                    or batch.succeeded_count != existing.succeeded_count
                    or batch.failed_count != existing.failed_count
                    or batch.skipped_count != existing.skipped_count
                    or batch.blocked_count != existing.blocked_count
                    or batch.expired_count != existing.expired_count
                    or batch.completed_at_utc != existing.completed_at_utc
                ):
                    return Result.fail(
                        ConflictError(
                            code="COMMAND_BATCH_ALREADY_TERMINAL",
                            message=(
                                f"DeviceCommandBatch '{batch.id}' is already terminal "
                                f"({existing.status}) and cannot be overwritten."
                            ),
                            remediation_hint="Do not overwrite completed command batches.",
                        )
                    )
                existing.callback_target = batch.callback_target
                existing.status = batch.status.value
                existing.temporal_workflow_id = batch.temporal_workflow_id
                existing.raw_event_id = batch.raw_event_id
                existing.expires_at_utc = batch.expires_at_utc
                existing.succeeded_count = batch.succeeded_count
                existing.failed_count = batch.failed_count
                existing.skipped_count = batch.skipped_count
                existing.blocked_count = batch.blocked_count
                existing.expired_count = batch.expired_count
                existing.completed_at_utc = batch.completed_at_utc
                await self._session.flush()
                return Result.ok(device_command_batch_to_domain(existing))
        except DuplicateEntityError:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_DEVICE_COMMAND_BATCH",
                    message=(
                        f"Batch '{batch.external_batch_id}' from '{batch.source_system}' "
                        "or temporal_workflow_id already exists."
                    ),
                    remediation_hint="Reuse the existing batch idempotently.",
                )
            )
        except ForeignKeyViolationError:
            return Result.fail(
                NotFoundError(
                    code="RAW_EVENT_NOT_FOUND",
                    message=f"Referenced raw_event_id '{batch.raw_event_id}' does not exist.",
                    remediation_hint="Persist raw_event_audit before linking a command batch.",
                )
            )
        except DatabaseError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_DEVICE_COMMAND_BATCH_STATE",
                    message=f"DeviceCommandBatch violated database constraints: {exc}",
                    remediation_hint="Verify status/completed_at_utc and batch counter invariants.",
                )
            )

    async def save_commands(
        self, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommand, ...], DomainError]:
        if not commands:
            return Result.ok(())
        seen_ids: set[str] = set()
        for cmd in commands:
            if cmd.id in seen_ids:
                return Result.fail(
                    ValidationError(
                        code="DUPLICATE_COMMAND_ID_IN_BATCH",
                        message=f"Duplicate DeviceCommand id '{cmd.id}' supplied in save_commands().",
                        remediation_hint="Deduplicate DeviceCommand entries by id before persisting.",
                    )
                )
            seen_ids.add(cmd.id)
        sorted_ids = sorted(seen_ids)
        existing_by_id: dict[str, DeviceCommandRecord] = {}
        for offset in range(0, len(sorted_ids), _COMMAND_QUERY_CHUNK_SIZE):
            chunk = sorted_ids[offset : offset + _COMMAND_QUERY_CHUNK_SIZE]
            existing_rows = (
                (
                    await self._session.execute(
                        select(DeviceCommandRecord)
                        .where(DeviceCommandRecord.id.in_(chunk))
                        .order_by(DeviceCommandRecord.id.asc())
                        .with_for_update()
                        .execution_options(populate_existing=True)
                    )
                )
                .scalars()
                .all()
            )
            for row in existing_rows:
                existing_by_id[row.id] = row
        for cmd in commands:
            existing = existing_by_id.get(cmd.id)
            if existing is None:
                continue
            if existing.batch_id != cmd.batch_id:
                return Result.fail(
                    ConflictError(
                        code="COMMAND_BATCH_MISMATCH",
                        message=f"DeviceCommand '{cmd.id}' belongs to batch '{existing.batch_id}', not '{cmd.batch_id}'.",
                        remediation_hint="Use the command's original parent batch_id.",
                    )
                )
            existing_status = DeviceCommandStatus(existing.status)
            existing_reason = (
                DisconnectReasonCode(existing.outcome_reason_code)
                if existing.outcome_reason_code is not None
                else None
            )
            if existing_status in TERMINAL_DEVICE_COMMAND_STATUSES and (
                cmd.status is not existing_status
                or cmd.outcome_reason_code is not existing_reason
                or cmd.outcome_detail != existing.outcome_detail
                or cmd.completed_at_utc != existing.completed_at_utc
            ):
                return Result.fail(
                    ConflictError(
                        code="COMMAND_ALREADY_TERMINAL",
                        message=(
                            f"DeviceCommand '{cmd.id}' is already terminal ({existing.status}) "
                            "and cannot be overwritten."
                        ),
                        remediation_hint="Audit late callbacks via late_callback_json without changing terminal status.",
                    )
                )
        persisted: list[DeviceCommandRecord] = []
        try:
            async with self._session.begin_nested(), intercept_db_errors():
                for cmd in commands:
                    existing = existing_by_id.get(cmd.id)
                    if existing is None:
                        record = device_command_to_record(cmd)
                        self._session.add(record)
                        persisted.append(record)
                    else:
                        _apply_command_updates(existing, cmd)
                        persisted.append(existing)
                await self._session.flush()
        except DuplicateEntityError:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_DEVICE_COMMAND",
                    message="Duplicate external_command_id or (hes_vendor, hes_command_id) conflict.",
                    remediation_hint="Ensure each meter command has a unique external_command_id and hes_command_id.",
                )
            )
        except ForeignKeyViolationError:
            return Result.fail(
                NotFoundError(
                    code="COMMAND_REFERENCE_NOT_FOUND",
                    message="DeviceCommand references a missing batch, connection, or delivery_ledger row.",
                    remediation_hint="Verify parent batch_id and foreign key references exist.",
                )
            )
        except DatabaseError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_DEVICE_COMMAND_STATE",
                    message=f"DeviceCommand violated database constraints: {exc}",
                    remediation_hint="Verify status, completed_at_utc, and HES transport invariants.",
                )
            )
        return Result.ok(tuple(device_command_to_domain(r) for r in persisted))

    async def get_command_by_id(self, command_id: str) -> DeviceCommand | None:
        record = await self._session.get(DeviceCommandRecord, command_id.strip())
        return None if record is None else device_command_to_domain(record)

    async def get_command_by_hes_command_id(
        self, *, hes_vendor: str, hes_command_id: str
    ) -> DeviceCommand | None:
        stmt = select(DeviceCommandRecord).where(
            DeviceCommandRecord.hes_vendor == hes_vendor.strip().lower(),
            DeviceCommandRecord.hes_command_id == hes_command_id.strip(),
        )
        record = (await self._session.execute(stmt)).scalar_one_or_none()
        return None if record is None else device_command_to_domain(record)

    async def list_commands_by_batch(
        self,
        batch_id: str,
        *,
        limit: int = 5000,
        offset: int = 0,
    ) -> tuple[DeviceCommand, ...]:
        stmt = (
            select(DeviceCommandRecord)
            .where(DeviceCommandRecord.batch_id == batch_id.strip())
            .order_by(DeviceCommandRecord.id.asc())
            .limit(max(1, min(limit, 5000)))
            .offset(max(0, offset))
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(device_command_to_domain(r) for r in rows)

    async def list_active_commands_by_account(
        self, account_number: str
    ) -> tuple[DeviceCommand, ...]:
        stmt = (
            select(DeviceCommandRecord)
            .where(
                DeviceCommandRecord.account_number == account_number.strip(),
                DeviceCommandRecord.status.in_(_NON_TERMINAL_CMD_STATUSES),
            )
            .order_by(DeviceCommandRecord.expires_at_utc.asc(), DeviceCommandRecord.id.asc())
        )
        rows = (await self._session.execute(stmt)).scalars().all()
        return tuple(device_command_to_domain(r) for r in rows)
