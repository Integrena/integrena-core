"""Stage 5 handler: micro-batched HES callback and payment-cleared signal processing."""

from __future__ import annotations

import structlog

from energy.entities.models import (
    CommandResponseMode,
    DeviceCommand,
    DeviceCommandRepositoryPort,
    DeviceCommandStatus,
    DisconnectReasonCode,
)
from energy.workflows.activities.remote_disconnect._common import ensure_utc, heartbeat_if_active
from energy.workflows.activities.remote_disconnect._support import RemoteDisconnectSupport
from energy.workflows.activities.remote_disconnect.signal_resolver import (
    BatchCommandIndex,
    parse_hes_callback_outcome,
    resolve_hes_signal_command,
)
from energy.workflows.contracts import ProcessSignalsBatchRequestDto, ProcessSignalsBatchResultDto
from seedwork import JsonDict
from temporal import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)

_UNKNOWN_CALLBACK_STATUS = "UNKNOWN"


class SignalProcessor:
    """Processes micro-batched HES callback and payment-cleared Claim-Check signals."""

    def __init__(
        self,
        *,
        support: RemoteDisconnectSupport,
        command_repo: DeviceCommandRepositoryPort,
    ) -> None:
        self._support = support
        self._command_repo = command_repo

    async def _resolve_signal_payload(
        self,
        *,
        raw_event_id: str,
        bronze_uri: str | None,
    ) -> JsonDict:
        if not raw_event_id.strip() and not bronze_uri:
            return {}
        res = await self._support.load_raw_event_json(
            raw_event_id=raw_event_id,
            bronze_uri=bronze_uri,
        )
        if res.is_err:
            err = res.unwrap_err()
            logger.error(
                "disconnect_signal_payload_load_failed",
                raw_event_id=raw_event_id,
                error_code=err.code,
                error=err.message,
            )
            raise_temporal_for_domain_error(err)
        return res.unwrap()

    async def execute(self, req: ProcessSignalsBatchRequestDto) -> ProcessSignalsBatchResultDto:
        batch = await self._support.load_batch_or_raise(
            req.batch_id,
            remediation_hint="Verify batch exists before processing signals.",
        )
        now_utc = ensure_utc(req.now_utc)
        processed_payment = 0
        cached_index: BatchCommandIndex | None = None

        async def _ensure_batch_index() -> BatchCommandIndex:
            nonlocal cached_index
            if cached_index is None:
                all_cmds = await self._support.load_all_batch_commands(batch.id)
                cached_index = BatchCommandIndex.from_commands(all_cmds)
            return cached_index

        for idx, pay_sig in enumerate(req.payment_signals):
            heartbeat_if_active(("payment_signal", idx))
            payload = await self._resolve_signal_payload(
                raw_event_id=pay_sig.raw_event_id,
                bronze_uri=pay_sig.bronze_uri,
            )
            raw_payload_acct = payload.get("account_number")
            acct: str | None = (
                pay_sig.account_number
                or (raw_payload_acct if isinstance(raw_payload_acct, str) else None)
                or (pay_sig.correlation_key if pay_sig.correlation_key.strip() else None)
            )
            raw_payload_serial = payload.get("meter_serial")
            serial: str | None = pay_sig.meter_serial or (
                raw_payload_serial if isinstance(raw_payload_serial, str) else None
            )
            raw_payload_ref = payload.get("payment_reference")
            pay_ref: str | None = pay_sig.payment_reference or (
                raw_payload_ref if isinstance(raw_payload_ref, str) else None
            )
            detail = (
                f"Skipped: payment cleared mid-wait (ref={pay_ref})."
                if pay_ref
                else "Skipped: payment cleared prior to HES disconnect dispatch."
            )
            clean_acct = acct.strip() if isinstance(acct, str) and acct.strip() else None
            clean_serial = serial.strip() if isinstance(serial, str) and serial.strip() else None

            candidates: list[DeviceCommand] = []
            if clean_acct:
                candidates.extend(
                    await self._command_repo.list_commands_by_batch_and_accounts(
                        batch.id, (clean_acct,)
                    )
                )
            if clean_serial and not candidates:
                batch_index = await _ensure_batch_index()
                for cid in batch_index.by_serial.get(clean_serial, ()):
                    matched = batch_index.by_id.get(cid)
                    if matched is not None and matched.status in (
                        DeviceCommandStatus.PENDING,
                        DeviceCommandStatus.WAITING_WINDOW,
                    ):
                        candidates.append(matched)

            seen_cids: set[str] = set()
            for cmd in candidates:
                if cmd.id in seen_cids:
                    continue
                seen_cids.add(cmd.id)
                if cmd.status not in (
                    DeviceCommandStatus.PENDING,
                    DeviceCommandStatus.WAITING_WINDOW,
                ):
                    continue
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.SKIPPED,
                    reason_code=DisconnectReasonCode.SKIPPED_PAYMENT_RECEIVED,
                    detail=detail,
                    completed_at_utc=now_utc,
                )
                if term_res.is_err:
                    err = term_res.unwrap_err()
                    logger.error(
                        "disconnect_payment_signal_transition_failed",
                        batch_id=batch.id,
                        command_id=cmd.id,
                        current_status=cmd.status.value,
                        error_code=err.code,
                        error=err.message,
                    )
                    continue
                term_cmd = term_res.unwrap()
                saved = await self._command_repo.save_commands((term_cmd,))
                if saved.is_err:
                    raise_temporal_for_domain_error(saved.unwrap_err())
                saved_cmds = saved.unwrap()
                if saved_cmds:
                    delivered = await self._support.deliver_streaming_command_callback(
                        batch=batch,
                        cmd=saved_cmds[0],
                        correlation_id=req.correlation_id,
                    )
                    if cached_index is not None:
                        cached_index.update(delivered)
                    processed_payment += 1
            await self._support.mark_raw_event_normalized(pay_sig.raw_event_id, now_utc)

        processed_hes = 0
        for idx, hes_sig in enumerate(req.hes_signals):
            heartbeat_if_active(("hes_signal", idx))
            payload = await self._resolve_signal_payload(
                raw_event_id=hes_sig.raw_event_id,
                bronze_uri=hes_sig.bronze_uri,
            )
            target_cmd = await resolve_hes_signal_command(
                command_repo=self._command_repo,
                batch_id=batch.id,
                sig=hes_sig,
                payload=payload,
                load_batch_index=_ensure_batch_index,
            )
            if target_cmd is None:
                logger.error(
                    "disconnect_hes_signal_unmatched",
                    batch_id=batch.id,
                    correlation_key=hes_sig.correlation_key,
                    command_id=hes_sig.command_id,
                    hes_command_id=hes_sig.hes_command_id,
                )
                await self._support.mark_raw_event_normalized(hes_sig.raw_event_id, now_utc)
                continue

            if target_cmd.is_terminal:
                if (
                    batch.response_mode is CommandResponseMode.STREAMING
                    and target_cmd.mdm_callback_delivery_id is None
                    and target_cmd.status
                    not in (DeviceCommandStatus.EXPIRED, DeviceCommandStatus.CANCELLED)
                ):
                    delivered = await self._support.deliver_streaming_command_callback(
                        batch=batch,
                        cmd=target_cmd,
                        correlation_id=req.correlation_id,
                    )
                    if cached_index is not None:
                        cached_index.update(delivered)
                    processed_hes += 1
                    await self._support.mark_raw_event_normalized(hes_sig.raw_event_id, now_utc)
                    continue
                late_payload: JsonDict = (
                    dict(payload)
                    if payload
                    else {
                        "status": hes_sig.status or _UNKNOWN_CALLBACK_STATUS,
                        "hes_command_id": hes_sig.hes_command_id,
                        "detail": hes_sig.detail,
                        "received_at_utc": now_utc.isoformat(),
                    }
                )
                audited = target_cmd.record_late_callback(late_payload)
                saved = await self._command_repo.save_commands((audited,))
                if saved.is_err:
                    raise_temporal_for_domain_error(saved.unwrap_err())
                saved_cmds = saved.unwrap()
                if cached_index is not None and saved_cmds:
                    cached_index.update(saved_cmds[0])
                processed_hes += 1
                await self._support.mark_raw_event_normalized(hes_sig.raw_event_id, now_utc)
                continue

            term_status, reason_code, detail = parse_hes_callback_outcome(payload, hes_sig)
            completed_at = (
                max(now_utc, target_cmd.dispatched_at_utc)
                if target_cmd.dispatched_at_utc is not None
                else now_utc
            )
            term_res = target_cmd.mark_terminal(
                status=term_status,
                reason_code=reason_code,
                detail=detail,
                completed_at_utc=completed_at,
            )
            if term_res.is_err:
                err = term_res.unwrap_err()
                logger.error(
                    "disconnect_hes_signal_transition_failed",
                    batch_id=batch.id,
                    command_id=target_cmd.id,
                    current_status=target_cmd.status.value,
                    target_status=term_status.value,
                    error_code=err.code,
                    error=err.message,
                )
            else:
                term_cmd = term_res.unwrap()
                saved = await self._command_repo.save_commands((term_cmd,))
                if saved.is_err:
                    raise_temporal_for_domain_error(saved.unwrap_err())
                saved_cmds = saved.unwrap()
                persisted_cmd = saved_cmds[0] if saved_cmds else term_cmd
                delivered = await self._support.deliver_streaming_command_callback(
                    batch=batch,
                    cmd=persisted_cmd,
                    correlation_id=req.correlation_id,
                )
                if cached_index is not None:
                    cached_index.update(delivered)
                processed_hes += 1
            await self._support.mark_raw_event_normalized(hes_sig.raw_event_id, now_utc)

        status_counts = await self._command_repo.count_commands_by_status(batch.id)
        remaining_async = status_counts.get(DeviceCommandStatus.DISPATCHED_ASYNC, 0)
        return ProcessSignalsBatchResultDto(
            processed_hes_signals=processed_hes,
            processed_payment_signals=processed_payment,
            remaining_async_count=remaining_async,
        )
