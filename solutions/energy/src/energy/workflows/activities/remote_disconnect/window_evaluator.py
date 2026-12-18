"""Stage 2 handler: regulatory disconnect window evaluation and deferral marking."""

from __future__ import annotations

from datetime import timedelta

import structlog

from energy.entities.models import (
    DeviceCommand,
    DeviceCommandBatchStatus,
    DeviceCommandRepositoryPort,
    DeviceCommandStatus,
    DisconnectPolicyRepositoryPort,
)
from energy.logic.rules import (
    WindowDecisionKind,
    evaluate_window_policy,
)
from energy.workflows.activities.remote_disconnect._common import (
    BATCH_PAGE_SIZE,
    ensure_utc,
    heartbeat_if_active,
)
from energy.workflows.activities.remote_disconnect._support import RemoteDisconnectSupport
from energy.workflows.contracts import EvaluateBatchWindowRequestDto, EvaluateBatchWindowResultDto
from temporal import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)


class WindowEvaluator:
    """Evaluates DB DisconnectPolicy & UtilityCalendarEvents for regulatory window clearance."""

    def __init__(
        self,
        *,
        support: RemoteDisconnectSupport,
        policy_repo: DisconnectPolicyRepositoryPort,
        command_repo: DeviceCommandRepositoryPort,
    ) -> None:
        self._support = support
        self._policy_repo = policy_repo
        self._command_repo = command_repo

    async def execute(self, req: EvaluateBatchWindowRequestDto) -> EvaluateBatchWindowResultDto:
        batch = await self._support.load_batch_or_raise(
            req.batch_id,
            remediation_hint="Verify the batch was initialized cleanly.",
        )
        now_utc = ensure_utc(req.now_utc)
        effective_policy_key = (req.policy_key.strip() or batch.policy_key).lower()
        policy = await self._support.load_active_policy(effective_policy_key)
        calendar_events = await self._policy_repo.list_calendar_events(
            start_date=now_utc.date() - timedelta(days=2),
            active_only=True,
        )
        win_res = evaluate_window_policy(
            now_utc=now_utc,
            policy=policy,
            calendar_events=calendar_events,
            expires_at_utc=batch.expires_at_utc,
        )

        if win_res.decision is WindowDecisionKind.DEFER_UNTIL:
            if (
                not batch.is_terminal
                and batch.status is not DeviceCommandBatchStatus.WAITING_WINDOW
            ):
                tr_res = batch.transition(status=DeviceCommandBatchStatus.WAITING_WINDOW)
                if tr_res.is_err:
                    err = tr_res.unwrap_err()
                    logger.error(
                        "disconnect_window_batch_transition_failed",
                        batch_id=batch.id,
                        current_status=batch.status.value,
                        error_code=err.code,
                        error=err.message,
                    )
                    raise_temporal_for_domain_error(err)
                save_b = await self._command_repo.save_batch(tr_res.unwrap())
                if save_b.is_err:
                    raise_temporal_for_domain_error(save_b.unwrap_err())
            offset = 0
            while True:
                heartbeat_if_active(("window_defer", offset))
                pending_page = await self._command_repo.list_commands_by_batch_and_status(
                    batch.id,
                    (DeviceCommandStatus.PENDING,),
                    limit=BATCH_PAGE_SIZE,
                    offset=0,
                )
                if not pending_page:
                    break
                waiting_updates: list[DeviceCommand] = []
                for cmd in pending_page:
                    w_res = cmd.mark_waiting_window(
                        reason_code=win_res.reason_code,
                        detail=win_res.detail,
                    )
                    if w_res.is_err:
                        err = w_res.unwrap_err()
                        logger.error(
                            "disconnect_window_command_defer_failed",
                            batch_id=batch.id,
                            command_id=cmd.id,
                            current_status=cmd.status.value,
                            error_code=err.code,
                            error=err.message,
                        )
                        continue
                    waiting_updates.append(w_res.unwrap())
                if not waiting_updates:
                    break
                save_c = await self._command_repo.save_commands(waiting_updates)
                if save_c.is_err:
                    raise_temporal_for_domain_error(save_c.unwrap_err())
                offset += len(waiting_updates)
                if len(pending_page) < BATCH_PAGE_SIZE:
                    break

        logger.info(
            "disconnect_window_evaluated",
            batch_id=batch.id,
            decision=win_res.decision.value,
            reason_code=win_res.reason_code.value,
            next_open_utc=win_res.next_open_utc.isoformat() if win_res.next_open_utc else None,
        )
        return EvaluateBatchWindowResultDto(
            decision=win_res.decision.value,
            reason_code=win_res.reason_code.value,
            detail=win_res.detail,
            next_open_utc=win_res.next_open_utc,
            window_closes_at_utc=win_res.window_closes_at_utc,
            expires_at_utc=batch.expires_at_utc,
        )
