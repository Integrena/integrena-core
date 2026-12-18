"""Stage 4 handler: bounded HES command chunk dispatch with delivery ledger idempotency."""

from __future__ import annotations

import structlog

from energy.entities.models import (
    DeviceCommandRepositoryPort,
    DeviceCommandStatus,
    DisconnectReasonCode,
    HesDispatchMode,
    MeterHesBindingRepositoryPort,
)
from energy.workflows.activities.remote_disconnect._common import (
    DELIVERY_STALE_IN_FLIGHT_CODE,
    ensure_utc,
    heartbeat_if_active,
    is_retryable_delivery_error,
    raise_for_retryable_delivery_error,
)
from energy.workflows.activities.remote_disconnect._support import RemoteDisconnectSupport
from energy.workflows.contracts import DispatchHesChunkRequestDto, DispatchHesChunkResultDto
from energy.workflows.gateways.ports import HesDeviceCommandPort
from temporal import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)


class HesChunkDispatcher:
    """Dispatches one bounded Claim-Check chunk of eligible meter commands to an HES."""

    def __init__(
        self,
        *,
        support: RemoteDisconnectSupport,
        command_repo: DeviceCommandRepositoryPort,
        meter_hes_binding_repo: MeterHesBindingRepositoryPort,
        hes_command_port: HesDeviceCommandPort,
    ) -> None:
        self._support = support
        self._command_repo = command_repo
        self._meter_hes_binding_repo = meter_hes_binding_repo
        self._hes_command_port = hes_command_port

    async def execute(self, req: DispatchHesChunkRequestDto) -> DispatchHesChunkResultDto:
        batch = await self._support.load_batch_or_raise(
            req.batch_id,
            remediation_hint="Verify batch initialization succeeded.",
        )
        now_utc = ensure_utc(req.now_utc)
        safe_limit = max(1, req.limit)
        if req.command_ids:
            chunk_commands = await self._command_repo.get_commands_by_ids(req.command_ids)
            has_more = False
        else:
            fetched = await self._command_repo.list_pending_commands_for_hes(
                batch.id,
                hes_vendor=req.hes_vendor,
                hes_connection_id=req.hes_connection_id,
                limit=safe_limit + 1,
            )
            has_more = len(fetched) > safe_limit
            chunk_commands = fetched[:safe_limit]

        sync_terminal_count = 0
        async_dispatched_count = 0
        failed_count = 0
        processed_count = 0

        for idx, cmd in enumerate(chunk_commands):
            heartbeat_if_active(("dispatch_chunk", idx))
            if cmd.is_terminal:
                continue
            if cmd.status is DeviceCommandStatus.DISPATCHED_ASYNC:
                async_dispatched_count += 1
                continue
            processed_count += 1

            hes_device_id = cmd.hes_device_id
            hes_connection_id = cmd.hes_connection_id or req.hes_connection_id
            hes_vendor = cmd.hes_vendor or req.hes_vendor
            if not hes_device_id:
                binding = await self._meter_hes_binding_repo.get_by_serial(cmd.meter_serial)
                if binding is None:
                    term_res = cmd.mark_terminal(
                        status=DeviceCommandStatus.FAILED,
                        reason_code=DisconnectReasonCode.FAILED_NO_HES_BINDING,
                        detail="Failed: meter lost HES binding prior to dispatch.",
                        completed_at_utc=now_utc,
                    )
                    if term_res.is_err:
                        err = term_res.unwrap_err()
                        logger.error(
                            "disconnect_dispatch_missing_binding_transition_failed",
                            batch_id=batch.id,
                            command_id=cmd.id,
                            current_status=cmd.status.value,
                            error_code=err.code,
                            error=err.message,
                        )
                    else:
                        term_cmd = term_res.unwrap()
                        saved = await self._command_repo.save_commands((term_cmd,))
                        if saved.is_err:
                            raise_temporal_for_domain_error(saved.unwrap_err())
                        saved_cmds = saved.unwrap()
                        if saved_cmds:
                            await self._support.deliver_streaming_command_callback(
                                batch=batch,
                                cmd=saved_cmds[0],
                                correlation_id=req.correlation_id,
                            )
                    failed_count += 1
                    continue
                hes_device_id = binding.hes_device_id
                hes_vendor = binding.hes_vendor
                hes_connection_id = hes_connection_id or binding.source_connection_id

            dispatch_res = await self._hes_command_port.dispatch_device_command(
                batch_id=batch.id,
                command=cmd,
                hes_vendor=hes_vendor,
                hes_device_id=hes_device_id,
                hes_connection_id=hes_connection_id,
                command_type=batch.command_type,
                correlation_id=req.correlation_id,
                expires_at_utc=cmd.expires_at_utc,
            )
            if dispatch_res.is_err:
                err = dispatch_res.unwrap_err()
                if is_retryable_delivery_error(err):
                    raise_for_retryable_delivery_error(err)
                if err.code == DELIVERY_STALE_IN_FLIGHT_CODE:
                    raise_temporal_for_domain_error(err)
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.FAILED,
                    reason_code=DisconnectReasonCode.FAILED_COMM_ERROR,
                    detail=err.message,
                    completed_at_utc=now_utc,
                    hes_vendor=hes_vendor,
                    hes_connection_id=hes_connection_id,
                    hes_device_id=hes_device_id,
                )
                if term_res.is_err:
                    tr_err = term_res.unwrap_err()
                    logger.error(
                        "disconnect_dispatch_failure_transition_failed",
                        batch_id=batch.id,
                        command_id=cmd.id,
                        current_status=cmd.status.value,
                        error_code=tr_err.code,
                        error=tr_err.message,
                    )
                else:
                    term_cmd = term_res.unwrap()
                    saved = await self._command_repo.save_commands((term_cmd,))
                    if saved.is_err:
                        raise_temporal_for_domain_error(saved.unwrap_err())
                    saved_cmds = saved.unwrap()
                    if saved_cmds:
                        await self._support.deliver_streaming_command_callback(
                            batch=batch,
                            cmd=saved_cmds[0],
                            correlation_id=req.correlation_id,
                        )
                failed_count += 1
                continue

            outcome = dispatch_res.unwrap()
            dispatched_at = max(now_utc, outcome.dispatched_at_utc)
            if outcome.dispatch_mode is HesDispatchMode.SYNC_TERMINAL:
                term_status = outcome.terminal_status or DeviceCommandStatus.FAILED
                term_reason = outcome.outcome_reason_code or (
                    DisconnectReasonCode.HES_DISCONNECTED
                    if term_status is DeviceCommandStatus.SUCCEEDED
                    else DisconnectReasonCode.FAILED_COMM_ERROR
                )
                term_res = cmd.mark_terminal(
                    status=term_status,
                    reason_code=term_reason,
                    detail=outcome.outcome_detail or "HES completed synchronous command.",
                    completed_at_utc=dispatched_at,
                    dispatched_at_utc=dispatched_at,
                    hes_vendor=outcome.hes_vendor,
                    hes_connection_id=outcome.hes_connection_id,
                    hes_transport=outcome.hes_transport,
                    hes_device_id=hes_device_id,
                    hes_command_id=outcome.hes_command_id,
                    hes_dispatch_mode=HesDispatchMode.SYNC_TERMINAL,
                    hes_delivery_ledger_id=outcome.delivery_ledger_id,
                )
                if term_res.is_err:
                    raise_temporal_for_domain_error(term_res.unwrap_err())
                term_cmd = term_res.unwrap()
                saved = await self._command_repo.save_commands((term_cmd,))
                if saved.is_err:
                    raise_temporal_for_domain_error(saved.unwrap_err())
                saved_cmds = saved.unwrap()
                persisted_cmd = saved_cmds[0] if saved_cmds else term_cmd
                await self._support.deliver_streaming_command_callback(
                    batch=batch,
                    cmd=persisted_cmd,
                    correlation_id=req.correlation_id,
                )
                if term_status is DeviceCommandStatus.SUCCEEDED:
                    sync_terminal_count += 1
                else:
                    failed_count += 1
            else:
                async_res = cmd.mark_dispatched_async(
                    hes_vendor=outcome.hes_vendor,
                    hes_connection_id=outcome.hes_connection_id,
                    hes_transport=outcome.hes_transport,
                    hes_device_id=hes_device_id,
                    hes_command_id=outcome.hes_command_id,
                    hes_delivery_ledger_id=outcome.delivery_ledger_id,
                    dispatched_at_utc=dispatched_at,
                )
                if async_res.is_err:
                    raise_temporal_for_domain_error(async_res.unwrap_err())
                saved = await self._command_repo.save_commands((async_res.unwrap(),))
                if saved.is_err:
                    raise_temporal_for_domain_error(saved.unwrap_err())
                async_dispatched_count += 1

        logger.info(
            "disconnect_hes_chunk_dispatched",
            batch_id=batch.id,
            hes_vendor=req.hes_vendor,
            chunk_size=len(chunk_commands),
            processed_count=processed_count,
            sync_terminal_count=sync_terminal_count,
            async_dispatched_count=async_dispatched_count,
            failed_count=failed_count,
            has_more=has_more,
        )
        return DispatchHesChunkResultDto(
            sync_terminal_count=sync_terminal_count,
            async_dispatched_count=async_dispatched_count,
            failed_count=failed_count,
            processed_count=processed_count,
            has_more=has_more,
        )
