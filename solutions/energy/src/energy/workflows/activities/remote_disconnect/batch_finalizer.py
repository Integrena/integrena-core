"""Stage 6 handler: batch finalization, best-effort HES cancel, and final MDM callback."""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass

import structlog

from energy.entities.models import (
    CommandResponseMode,
    DeviceCommand,
    DeviceCommandBatchStatus,
    DeviceCommandRepositoryPort,
    DeviceCommandStatus,
    DisconnectPolicyRepositoryPort,
    DisconnectReasonCode,
)
from energy.workflows.activities.remote_disconnect._common import (
    FINALIZE_FLUSH_CHUNK_SIZE,
    MdmCallbackEventKind,
    ensure_utc,
    heartbeat_if_active,
    is_retryable_delivery_error,
    raise_for_retryable_delivery_error,
)
from energy.workflows.activities.remote_disconnect._support import RemoteDisconnectSupport
from energy.workflows.contracts import (
    FinalizationReason,
    FinalizeDisconnectBatchRequestDto,
    FinalizeDisconnectBatchResultDto,
)
from energy.workflows.gateways.ports import HesDeviceCommandPort, MdmCommandCallbackPort
from temporal import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class BatchOutcomeCounts:
    """Typed terminal command outcome totals for a finalized DeviceCommandBatch."""

    succeeded: int = 0
    failed: int = 0
    skipped: int = 0
    blocked: int = 0
    expired: int = 0
    cancelled: int = 0


def _count_command_outcomes(commands: Sequence[DeviceCommand]) -> BatchOutcomeCounts:
    tally = Counter(cmd.status for cmd in commands)
    return BatchOutcomeCounts(
        succeeded=tally[DeviceCommandStatus.SUCCEEDED],
        failed=tally[DeviceCommandStatus.FAILED],
        skipped=tally[DeviceCommandStatus.SKIPPED],
        blocked=tally[DeviceCommandStatus.BLOCKED],
        expired=tally[DeviceCommandStatus.EXPIRED],
        cancelled=tally[DeviceCommandStatus.CANCELLED],
    )


def _resolve_terminal_batch_status(
    *,
    total_count: int,
    counts: BatchOutcomeCounts,
    cancelled: bool,
) -> DeviceCommandBatchStatus:
    if cancelled and counts.cancelled > 0 and counts.succeeded == 0:
        return DeviceCommandBatchStatus.CANCELLED
    if counts.expired == total_count:
        return DeviceCommandBatchStatus.EXPIRED
    if counts.failed == 0 and counts.expired == 0 and counts.cancelled == 0:
        return DeviceCommandBatchStatus.COMPLETED
    return DeviceCommandBatchStatus.PARTIAL


class BatchFinalizer:
    """Closes non-terminal commands, cancels HES on expiry/cancel, and sends final MDM callback."""

    def __init__(
        self,
        *,
        support: RemoteDisconnectSupport,
        policy_repo: DisconnectPolicyRepositoryPort,
        command_repo: DeviceCommandRepositoryPort,
        hes_command_port: HesDeviceCommandPort,
        mdm_callback_port: MdmCommandCallbackPort,
    ) -> None:
        self._support = support
        self._policy_repo = policy_repo
        self._command_repo = command_repo
        self._hes_command_port = hes_command_port
        self._mdm_callback_port = mdm_callback_port

    async def _best_effort_hes_cancel(
        self,
        *,
        batch_id: str,
        cmd: DeviceCommand,
        reason: str,
        correlation_id: str,
    ) -> None:
        cancel_res = await self._hes_command_port.cancel_device_command(
            batch_id=batch_id,
            command=cmd,
            reason=reason,
            correlation_id=correlation_id,
        )
        if cancel_res.is_err:
            logger.error(
                "disconnect_hes_best_effort_cancel_failed",
                batch_id=batch_id,
                command_id=cmd.id,
                hes_command_id=cmd.hes_command_id,
                error=cancel_res.unwrap_err().message,
            )

    async def execute(
        self,
        req: FinalizeDisconnectBatchRequestDto,
    ) -> FinalizeDisconnectBatchResultDto:
        batch = await self._support.load_batch_or_raise(
            req.batch_id,
            remediation_hint="Verify batch exists before finalization.",
        )
        now_utc = ensure_utc(req.now_utc)
        effective_policy_key = (req.policy_key.strip() or batch.policy_key).lower()
        policy = await self._policy_repo.get_policy(effective_policy_key)
        cancel_hes_on_expiry = policy.cancel_hes_on_expiry if policy is not None else True
        commands = await self._support.load_all_batch_commands(batch.id)
        final_commands: list[DeviceCommand] = []
        to_persist: list[DeviceCommand] = []
        is_cancelled = req.finalization_reason is FinalizationReason.CANCELLED
        is_expired_before_window = (
            req.finalization_reason is FinalizationReason.EXPIRED_BEFORE_WINDOW
        )

        for idx, cmd in enumerate(commands):
            if idx % 50 == 0:
                heartbeat_if_active(("finalize", idx))
            if cmd.is_terminal:
                final_commands.append(cmd)
                continue

            completed_at = (
                max(now_utc, cmd.dispatched_at_utc)
                if cmd.dispatched_at_utc is not None
                else now_utc
            )
            if is_cancelled:
                if cmd.status is DeviceCommandStatus.DISPATCHED_ASYNC and cmd.hes_command_id:
                    heartbeat_if_active(("finalize_hes_cancel", idx, cmd.id))
                    await self._best_effort_hes_cancel(
                        batch_id=batch.id,
                        cmd=cmd,
                        reason=req.cancel_reason or "Cancelled by operator",
                        correlation_id=req.correlation_id,
                    )
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.CANCELLED,
                    reason_code=DisconnectReasonCode.CANCELLED_BY_OPERATOR,
                    detail=req.cancel_reason or "Cancelled by operator.",
                    completed_at_utc=completed_at,
                )
            elif is_expired_before_window:
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.EXPIRED,
                    reason_code=DisconnectReasonCode.EXPIRED_BEFORE_WINDOW,
                    detail="Command expired before regulatory disconnect window opened.",
                    completed_at_utc=completed_at,
                )
            else:
                if (
                    cmd.status is DeviceCommandStatus.DISPATCHED_ASYNC
                    and cancel_hes_on_expiry
                    and cmd.hes_command_id
                ):
                    heartbeat_if_active(("finalize_hes_cancel", idx, cmd.id))
                    await self._best_effort_hes_cancel(
                        batch_id=batch.id,
                        cmd=cmd,
                        reason="Command TTL expired while awaiting HES confirmation",
                        correlation_id=req.correlation_id,
                    )
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.EXPIRED,
                    reason_code=DisconnectReasonCode.EXPIRED_AWAITING_HES,
                    detail="Command TTL expired before HES returned a terminal outcome.",
                    completed_at_utc=completed_at,
                )

            if term_res.is_ok:
                closed = term_res.unwrap()
                final_commands.append(closed)
                to_persist.append(closed)
                if len(to_persist) >= FINALIZE_FLUSH_CHUNK_SIZE:
                    heartbeat_if_active(("finalize_save_chunk", idx))
                    save_c = await self._command_repo.save_commands(to_persist)
                    if save_c.is_err:
                        raise_temporal_for_domain_error(save_c.unwrap_err())
                    to_persist.clear()
            else:
                err = term_res.unwrap_err()
                logger.error(
                    "disconnect_finalize_command_transition_failed",
                    batch_id=batch.id,
                    command_id=cmd.id,
                    current_status=cmd.status.value,
                    error_code=err.code,
                    error=err.message,
                )
                final_commands.append(cmd)

        if to_persist:
            heartbeat_if_active(("finalize_save_tail", len(to_persist)))
            save_c = await self._command_repo.save_commands(to_persist)
            if save_c.is_err:
                raise_temporal_for_domain_error(save_c.unwrap_err())
            to_persist.clear()

        if batch.response_mode is CommandResponseMode.STREAMING:
            swept_commands: list[DeviceCommand] = []
            for idx, final_cmd in enumerate(final_commands):
                if final_cmd.mdm_callback_delivery_id is None:
                    heartbeat_if_active(("finalize_stream_sweep", idx))
                    delivered_cmd = await self._support.deliver_streaming_command_callback(
                        batch=batch,
                        cmd=final_cmd,
                        correlation_id=req.correlation_id,
                    )
                    swept_commands.append(delivered_cmd)
                else:
                    swept_commands.append(final_cmd)
            final_commands = swept_commands

        counts = _count_command_outcomes(final_commands)
        batch_status = _resolve_terminal_batch_status(
            total_count=batch.total_count,
            counts=counts,
            cancelled=is_cancelled,
        )

        if not batch.is_terminal:
            completed_at = max(now_utc, batch.created_at_utc)
            tr_res = batch.transition(
                status=batch_status,
                succeeded_count=counts.succeeded,
                failed_count=counts.failed,
                skipped_count=counts.skipped,
                blocked_count=counts.blocked,
                expired_count=counts.expired,
                cancelled_count=counts.cancelled,
                completed_at_utc=completed_at,
            )
            if tr_res.is_err:
                raise_temporal_for_domain_error(tr_res.unwrap_err())
            save_b = await self._command_repo.save_batch(tr_res.unwrap())
            if save_b.is_err:
                raise_temporal_for_domain_error(save_b.unwrap_err())
            batch = save_b.unwrap()

        event_kind = (
            MdmCallbackEventKind.BATCH_COMPLETED.value
            if batch.response_mode is CommandResponseMode.STREAMING
            else MdmCallbackEventKind.AGGREGATED_FINAL.value
        )
        callback_delivered = False
        callback_ledger_id: str | None = None
        cb_res = await self._mdm_callback_port.deliver_command_callback(
            batch=batch,
            commands=tuple(final_commands),
            event_kind=event_kind,
            idempotency_key=f"mdm-cb-final:{batch.id}",
            correlation_id=req.correlation_id,
        )
        if cb_res.is_ok:
            callback_delivered = True
            callback_ledger_id = cb_res.unwrap().delivery_ledger_id
        else:
            cb_err = cb_res.unwrap_err()
            if is_retryable_delivery_error(cb_err):
                raise_for_retryable_delivery_error(cb_err)
            logger.error(
                "disconnect_final_callback_failed",
                batch_id=batch.id,
                event_kind=event_kind,
                error_code=cb_err.code,
                error=cb_err.message,
            )

        await self._support.mark_raw_event_normalized(batch.raw_event_id, now_utc)
        logger.info(
            "disconnect_batch_finalized",
            batch_id=batch.id,
            status=batch.status.value,
            total_count=batch.total_count,
            succeeded_count=counts.succeeded,
            failed_count=counts.failed,
            skipped_count=counts.skipped,
            blocked_count=counts.blocked,
            expired_count=counts.expired,
            cancelled_count=counts.cancelled,
            callback_delivered=callback_delivered,
        )
        return FinalizeDisconnectBatchResultDto(
            batch_id=batch.id,
            external_batch_id=batch.external_batch_id,
            status=batch.status.value,
            total_count=batch.total_count,
            succeeded_count=counts.succeeded,
            failed_count=counts.failed,
            skipped_count=counts.skipped,
            blocked_count=counts.blocked,
            expired_count=counts.expired,
            cancelled_count=counts.cancelled,
            callback_delivered=callback_delivered,
            callback_delivery_ledger_id=callback_ledger_id,
        )
