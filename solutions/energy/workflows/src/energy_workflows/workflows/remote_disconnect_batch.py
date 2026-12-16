"""100% deterministic Temporal workflow for Credit-Driven Remote Meter Disconnection.

Transport-agnostic across Webhook and Kafka ingress/egress, DB-policy & calendar gated,
supporting both synchronous and asynchronous HES execution, streaming or aggregated MDM
callbacks, mid-wait payment clearance signals, operator cancellation, TTL expiry with
best-effort HES cancellation, and bounded-history Continue-As-New.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from typing import NoReturn

from temporalio import workflow

from energy_canonical import WindowDecisionKind
from energy_workflows.contracts import (
    ACTIVITY_DISPATCH_HES_CHUNK,
    ACTIVITY_EVALUATE_DISCONNECT_WINDOW,
    ACTIVITY_FINALIZE_DISCONNECT_BATCH,
    ACTIVITY_INIT_DISCONNECT_BATCH,
    ACTIVITY_PLAN_DISCONNECT_DISPATCH,
    ACTIVITY_PROCESS_DISCONNECT_SIGNALS,
    DEFAULT_HES_RESPONSES_CONSUMER_GROUP,
    DEFAULT_REMOTE_DISCONNECT_CONSUMER_GROUP,
    HES_COMMAND_RESPONSES_TRIGGER_NAME,
    MAX_SIGNALS_PER_ACTIVITY,
    REMOTE_DISCONNECT_COMMANDS_TRIGGER_NAME,
    REMOTE_DISCONNECT_WORKFLOW_NAME,
    SIGNAL_CANCEL_BATCH,
    SIGNAL_HES_COMMAND_RESULT,
    SIGNAL_PAYMENT_CLEARED,
    CancelDisconnectBatchSignal,
    DisconnectBatchPhase,
    DispatchHesChunkRequestDto,
    DispatchHesChunkResultDto,
    EvaluateBatchWindowRequestDto,
    EvaluateBatchWindowResultDto,
    FinalizationReason,
    FinalizeDisconnectBatchRequestDto,
    FinalizeDisconnectBatchResultDto,
    HesCommandResultSignal,
    HesDispatchGroupDto,
    InitializeBatchRequestDto,
    InitializeBatchResultDto,
    PaymentClearedSignal,
    PlanDispatchRequestDto,
    PlanDispatchResultDto,
    ProcessSignalsBatchRequestDto,
    ProcessSignalsBatchResultDto,
    RemoteDisconnectBatchInput,
    RemoteDisconnectBatchOutcomeDto,
    RemoteDisconnectBatchProgressDto,
    UtilityTopic,
)
from temporal.contracts import (
    DEFAULT_HISTORY_CONTINUE_AS_NEW_EVENTS,
    StreamDispatchMode,
    WorkflowTaskQueue,
    egress_task_queue,
)
from temporal.errors import build_activity_retry_policy
from temporal.registry import stream_trigger, workflow_tier

_MAX_WINDOW_DEFERRAL_ITERATIONS = 100
_MAX_SIGNAL_DRAIN_BATCHES_PER_PASS = 10


@stream_trigger(
    trigger_name=REMOTE_DISCONNECT_COMMANDS_TRIGGER_NAME,
    topic=UtilityTopic.COMMANDS_INBOUND.value,
    consumer_group=DEFAULT_REMOTE_DISCONNECT_CONSUMER_GROUP,
    dispatch_mode=StreamDispatchMode.START_ASYNC,
)
@stream_trigger(
    trigger_name=HES_COMMAND_RESPONSES_TRIGGER_NAME,
    topic=UtilityTopic.HES_COMMAND_RESPONSES.value,
    consumer_group=DEFAULT_HES_RESPONSES_CONSUMER_GROUP,
    dispatch_mode=StreamDispatchMode.SIGNAL_WORKFLOW,
    signal_name=SIGNAL_HES_COMMAND_RESULT,
    correlation_key_path="command_id",
    fallback_correlation_key_paths=("hes_command_id",),
)
@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(
        ACTIVITY_INIT_DISCONNECT_BATCH,
        ACTIVITY_EVALUATE_DISCONNECT_WINDOW,
        ACTIVITY_PLAN_DISCONNECT_DISPATCH,
        ACTIVITY_DISPATCH_HES_CHUNK,
        ACTIVITY_PROCESS_DISCONNECT_SIGNALS,
        ACTIVITY_FINALIZE_DISCONNECT_BATCH,
    ),
)
@workflow.defn(name=REMOTE_DISCONNECT_WORKFLOW_NAME)
class RemoteDisconnectBatchWorkflow:
    """Durable multi-meter credit-driven remote disconnect orchestrator."""

    def __init__(self) -> None:
        self._batch_id: str | None = None
        self._policy_key: str = ""
        self._phase: DisconnectBatchPhase = DisconnectBatchPhase.INITIALIZING
        self._total_count: int = 0
        self._pending_async_count: int = 0
        self._hes_signals: list[HesCommandResultSignal] = []
        self._payment_signals: list[PaymentClearedSignal] = []
        self._cancel_requested: bool = False
        self._cancel_reason: str | None = None
        self._next_window_open_utc: datetime | None = None
        self._window_closes_at_utc: datetime | None = None
        self._expires_at_utc: datetime | None = None
        self._signal_drain_lock = asyncio.Lock()

    @workflow.signal(name=SIGNAL_HES_COMMAND_RESULT)
    def on_hes_command_result(self, signal: HesCommandResultSignal) -> None:
        """Buffer an asynchronous HES command outcome Claim-Check signal."""
        self._hes_signals.append(signal)

    @workflow.signal(name=SIGNAL_PAYMENT_CLEARED)
    def on_payment_cleared(self, signal: PaymentClearedSignal) -> None:
        """Buffer a real-time CIS payment-cleared signal to skip pending meter disconnects."""
        self._payment_signals.append(signal)

    @workflow.signal(name=SIGNAL_CANCEL_BATCH)
    def on_cancel_batch(self, signal: CancelDisconnectBatchSignal) -> None:
        """Request immediate cancellation of all non-terminal commands in this batch."""
        self._cancel_requested = True
        self._cancel_reason = signal.reason.strip() or "Cancelled by operator"

    @workflow.query(name="get_progress")
    def get_progress(self) -> RemoteDisconnectBatchProgressDto:
        """Return live orchestration state for operator and cockpit observability."""
        return RemoteDisconnectBatchProgressDto(
            batch_id=self._batch_id,
            phase=self._phase.value,
            total_count=self._total_count,
            pending_async_count=self._pending_async_count,
            buffered_hes_signals=len(self._hes_signals),
            buffered_payment_signals=len(self._payment_signals),
            cancel_requested=self._cancel_requested,
            next_window_open_utc=self._next_window_open_utc,
            expires_at_utc=self._expires_at_utc,
        )

    def _should_continue_as_new(self) -> bool:
        info = workflow.info()
        return (
            info.is_continue_as_new_suggested()
            or info.get_current_history_length() >= DEFAULT_HISTORY_CONTINUE_AS_NEW_EVENTS
        )

    async def _drain_buffered_signals(
        self,
        *,
        batch_id: str,
        correlation_id: str,
        max_batches: int = _MAX_SIGNAL_DRAIN_BATCHES_PER_PASS,
    ) -> None:
        """Drain buffered HES & payment signals in bounded Claim-Check micro-batches."""
        async with self._signal_drain_lock:
            retry_policy = build_activity_retry_policy(
                initial_interval_seconds=1.0,
                maximum_interval_seconds=30.0,
                maximum_attempts=5,
            )
            batches_run = 0
            while (self._hes_signals or self._payment_signals) and batches_run < max_batches:
                hes_slice = tuple(self._hes_signals[:MAX_SIGNALS_PER_ACTIVITY])
                del self._hes_signals[: len(hes_slice)]
                remaining_capacity = max(0, MAX_SIGNALS_PER_ACTIVITY - len(hes_slice))
                pay_slice = tuple(self._payment_signals[:remaining_capacity])
                del self._payment_signals[: len(pay_slice)]

                res: ProcessSignalsBatchResultDto = await workflow.execute_activity(
                    ACTIVITY_PROCESS_DISCONNECT_SIGNALS,
                    ProcessSignalsBatchRequestDto(
                        batch_id=batch_id,
                        correlation_id=correlation_id,
                        hes_signals=hes_slice,
                        payment_signals=pay_slice,
                        now_utc=workflow.now(),
                    ),
                    task_queue=WorkflowTaskQueue.DEFAULT.value,
                    start_to_close_timeout=timedelta(seconds=60),
                    heartbeat_timeout=timedelta(seconds=20),
                    retry_policy=retry_policy,
                    result_type=ProcessSignalsBatchResultDto,
                )
                self._pending_async_count = res.remaining_async_count
                batches_run += 1

    async def _reconcile_signals_and_async_count(
        self,
        *,
        batch_id: str,
        correlation_id: str,
    ) -> int:
        """Drain any buffered signals and read authoritative remaining async count from DB."""
        if self._hes_signals or self._payment_signals:
            await self._drain_buffered_signals(
                batch_id=batch_id,
                correlation_id=correlation_id,
                max_batches=50,
            )
            return self._pending_async_count

        async with self._signal_drain_lock:
            retry_policy = build_activity_retry_policy(
                initial_interval_seconds=1.0,
                maximum_interval_seconds=30.0,
                maximum_attempts=5,
            )
            res: ProcessSignalsBatchResultDto = await workflow.execute_activity(
                ACTIVITY_PROCESS_DISCONNECT_SIGNALS,
                ProcessSignalsBatchRequestDto(
                    batch_id=batch_id,
                    correlation_id=correlation_id,
                    hes_signals=(),
                    payment_signals=(),
                    now_utc=workflow.now(),
                ),
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                start_to_close_timeout=timedelta(seconds=60),
                heartbeat_timeout=timedelta(seconds=20),
                retry_policy=retry_policy,
                result_type=ProcessSignalsBatchResultDto,
            )
            self._pending_async_count = res.remaining_async_count
            return self._pending_async_count

    def _is_expired(self) -> bool:
        return self._expires_at_utc is not None and workflow.now() >= self._expires_at_utc

    def _is_window_closed(self) -> bool:
        return (
            self._window_closes_at_utc is not None and workflow.now() >= self._window_closes_at_utc
        )

    async def _dispatch_hes_group(
        self,
        *,
        batch_id: str,
        correlation_id: str,
        group: HesDispatchGroupDto,
        chunk_size: int,
    ) -> tuple[int, int, bool, bool]:
        """Dispatch one vendor HES group sequentially in rate-paced Claim-Check chunks.

        Returns ``(async_dispatched_count, sync_terminal_count, paused_for_window, needs_continue_as_new)``.
        """
        task_queue = egress_task_queue(group.hes_vendor)
        retry_policy = build_activity_retry_policy(
            initial_interval_seconds=1.0,
            maximum_interval_seconds=30.0,
            maximum_attempts=4,
        )
        async_total = 0
        sync_total = 0
        paused_for_window = False
        needs_can = False
        safe_chunk_size = max(1, chunk_size)
        max_chunks = (max(1, group.pending_count) // safe_chunk_size) + 2

        for _ in range(max_chunks):
            if self._cancel_requested or self._is_expired():
                break
            if self._is_window_closed():
                paused_for_window = True
                break
            if self._payment_signals or self._hes_signals:
                await self._drain_buffered_signals(
                    batch_id=batch_id,
                    correlation_id=correlation_id,
                )
                if self._cancel_requested or self._is_expired():
                    break
                if self._is_window_closed():
                    paused_for_window = True
                    break
            if self._should_continue_as_new():
                needs_can = True
                break

            chunk_res: DispatchHesChunkResultDto = await workflow.execute_activity(
                ACTIVITY_DISPATCH_HES_CHUNK,
                DispatchHesChunkRequestDto(
                    batch_id=batch_id,
                    hes_vendor=group.hes_vendor,
                    hes_connection_id=group.hes_connection_id,
                    limit=safe_chunk_size,
                    correlation_id=correlation_id,
                    now_utc=workflow.now(),
                ),
                task_queue=task_queue,
                start_to_close_timeout=timedelta(seconds=120),
                heartbeat_timeout=timedelta(seconds=30),
                retry_policy=retry_policy,
                result_type=DispatchHesChunkResultDto,
            )
            async_total += chunk_res.async_dispatched_count
            sync_total += chunk_res.sync_terminal_count + chunk_res.failed_count

            if not chunk_res.has_more or chunk_res.processed_count == 0:
                break

            if (
                not self._cancel_requested
                and not self._is_expired()
                and group.max_commands_per_min > 0
            ):
                pace_seconds = (
                    chunk_res.processed_count / float(group.max_commands_per_min)
                ) * 60.0
                now = workflow.now()
                if self._window_closes_at_utc is not None:
                    rem_win = (self._window_closes_at_utc - now).total_seconds()
                    if rem_win <= 0.0:
                        paused_for_window = True
                        break
                    pace_seconds = min(pace_seconds, rem_win)
                if self._expires_at_utc is not None:
                    rem_exp = (self._expires_at_utc - now).total_seconds()
                    if rem_exp <= 0.0:
                        break
                    pace_seconds = min(pace_seconds, rem_exp)
                if pace_seconds > 0.0:
                    pace_deadline = now + timedelta(seconds=pace_seconds)
                    while True:
                        if self._cancel_requested or self._is_expired():
                            break
                        if self._is_window_closed():
                            paused_for_window = True
                            break
                        if self._payment_signals or self._hes_signals:
                            await self._drain_buffered_signals(
                                batch_id=batch_id,
                                correlation_id=correlation_id,
                            )
                            continue
                        remaining_pace = (pace_deadline - workflow.now()).total_seconds()
                        if remaining_pace <= 0.0:
                            break
                        try:
                            await workflow.wait_condition(
                                lambda: (
                                    self._cancel_requested
                                    or bool(self._payment_signals)
                                    or bool(self._hes_signals)
                                ),
                                timeout=timedelta(seconds=remaining_pace),
                            )
                        except TimeoutError:
                            break

        return async_total, sync_total, paused_for_window, needs_can

    async def _finalize(
        self,
        *,
        batch_id: str,
        policy_key: str,
        correlation_id: str,
        finalization_reason: FinalizationReason = FinalizationReason.TTL_EXPIRED,
        cancel_reason: str | None = None,
    ) -> RemoteDisconnectBatchOutcomeDto:
        self._phase = DisconnectBatchPhase.FINALIZING
        while self._hes_signals or self._payment_signals:
            await self._drain_buffered_signals(
                batch_id=batch_id,
                correlation_id=correlation_id,
                max_batches=50,
            )
        effective_reason = (
            FinalizationReason.CANCELLED
            if finalization_reason is FinalizationReason.CANCELLED or self._cancel_requested
            else finalization_reason
        )
        effective_cancel_reason = cancel_reason or self._cancel_reason
        final_res: FinalizeDisconnectBatchResultDto = await workflow.execute_activity(
            ACTIVITY_FINALIZE_DISCONNECT_BATCH,
            FinalizeDisconnectBatchRequestDto(
                batch_id=batch_id,
                policy_key=policy_key,
                correlation_id=correlation_id,
                now_utc=workflow.now(),
                finalization_reason=effective_reason,
                cancel_reason=effective_cancel_reason,
            ),
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(minutes=10),
            heartbeat_timeout=timedelta(seconds=30),
            retry_policy=build_activity_retry_policy(
                initial_interval_seconds=1.0,
                maximum_interval_seconds=30.0,
                maximum_attempts=5,
            ),
            result_type=FinalizeDisconnectBatchResultDto,
        )
        # Persist any signals that arrived while finalize_disconnect_batch executed.
        while self._hes_signals or self._payment_signals:
            await self._drain_buffered_signals(
                batch_id=batch_id,
                correlation_id=correlation_id,
                max_batches=50,
            )
        self._phase = DisconnectBatchPhase.COMPLETED
        return RemoteDisconnectBatchOutcomeDto(
            batch_id=final_res.batch_id,
            external_batch_id=final_res.external_batch_id,
            status=final_res.status,
            total_count=final_res.total_count,
            succeeded_count=final_res.succeeded_count,
            failed_count=final_res.failed_count,
            skipped_count=final_res.skipped_count,
            blocked_count=final_res.blocked_count,
            expired_count=final_res.expired_count,
            cancelled_count=final_res.cancelled_count,
            callback_delivered=final_res.callback_delivered,
            callback_delivery_ledger_id=final_res.callback_delivery_ledger_id,
        )

    async def _trigger_continue_as_new(
        self,
        cmd: RemoteDisconnectBatchInput,
        *,
        batch_id: str,
        dispatched_phase_complete: bool,
    ) -> NoReturn:
        # Drain large signal backlogs before Continue-As-New so carried input stays well under 2 MiB.
        while len(self._hes_signals) + len(self._payment_signals) > MAX_SIGNALS_PER_ACTIVITY:
            await self._drain_buffered_signals(
                batch_id=batch_id,
                correlation_id=cmd.correlation_id,
                max_batches=10,
            )
        workflow.continue_as_new(
            RemoteDisconnectBatchInput(
                raw_event_id=cmd.raw_event_id,
                correlation_id=cmd.correlation_id,
                endpoint_slug=cmd.endpoint_slug,
                event_name=cmd.event_name,
                bronze_uri=cmd.bronze_uri,
                source_transport=cmd.source_transport,
                policy_key=self._policy_key or cmd.policy_key,
                batch_id=batch_id,
                total_count=self._total_count,
                pending_async_count=self._pending_async_count,
                expires_at_utc=self._expires_at_utc,
                window_closes_at_utc=self._window_closes_at_utc,
                cancel_requested=self._cancel_requested,
                cancel_reason=self._cancel_reason,
                dispatched_phase_complete=dispatched_phase_complete,
                hes_signals_backlog=tuple(self._hes_signals),
                payment_signals_backlog=tuple(self._payment_signals),
            )
        )

    @workflow.run
    async def run(self, cmd: RemoteDisconnectBatchInput) -> RemoteDisconnectBatchOutcomeDto:
        # Restore carry-over state if resuming via Continue-As-New.
        self._policy_key = cmd.policy_key
        if cmd.hes_signals_backlog:
            self._hes_signals.extend(cmd.hes_signals_backlog)
        if cmd.payment_signals_backlog:
            self._payment_signals.extend(cmd.payment_signals_backlog)
        if cmd.cancel_requested:
            self._cancel_requested = True
            self._cancel_reason = cmd.cancel_reason

        standard_retry = build_activity_retry_policy(
            initial_interval_seconds=1.0,
            maximum_interval_seconds=30.0,
            maximum_attempts=5,
        )

        # Stage 1: Idempotent Initialization (skipped on Continue-As-New)
        if cmd.batch_id is None:
            self._phase = DisconnectBatchPhase.INITIALIZING
            init_res: InitializeBatchResultDto = await workflow.execute_activity(
                ACTIVITY_INIT_DISCONNECT_BATCH,
                InitializeBatchRequestDto(
                    raw_event_id=cmd.raw_event_id,
                    correlation_id=cmd.correlation_id,
                    workflow_id=workflow.info().workflow_id,
                    endpoint_slug=cmd.endpoint_slug,
                    bronze_uri=cmd.bronze_uri,
                    source_transport=cmd.source_transport,
                    policy_key=cmd.policy_key,
                    now_utc=workflow.now(),
                ),
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                start_to_close_timeout=timedelta(seconds=60),
                heartbeat_timeout=timedelta(seconds=20),
                retry_policy=standard_retry,
                result_type=InitializeBatchResultDto,
            )
            batch_id = init_res.batch_id
            self._batch_id = batch_id
            self._policy_key = init_res.policy_key
            self._total_count = init_res.total_count
            self._expires_at_utc = init_res.expires_at_utc
            if init_res.already_terminal:
                return await self._finalize(
                    batch_id=batch_id,
                    policy_key=self._policy_key,
                    correlation_id=cmd.correlation_id,
                    finalization_reason=FinalizationReason.COMPLETED,
                )
        else:
            batch_id = cmd.batch_id
            self._batch_id = batch_id
            self._total_count = cmd.total_count
            self._pending_async_count = cmd.pending_async_count
            self._expires_at_utc = cmd.expires_at_utc
            self._window_closes_at_utc = cmd.window_closes_at_utc

        if not cmd.dispatched_phase_complete:
            for _window_cycle in range(_MAX_WINDOW_DEFERRAL_ITERATIONS):
                # Stage 2: DB Policy / Calendar / Happy Hour Window Gate
                self._phase = DisconnectBatchPhase.WAITING_WINDOW
                window_allowed = False
                for _ in range(_MAX_WINDOW_DEFERRAL_ITERATIONS):
                    if self._cancel_requested:
                        return await self._finalize(
                            batch_id=batch_id,
                            policy_key=self._policy_key,
                            correlation_id=cmd.correlation_id,
                            finalization_reason=FinalizationReason.CANCELLED,
                            cancel_reason=self._cancel_reason,
                        )
                    if self._payment_signals or self._hes_signals:
                        await self._drain_buffered_signals(
                            batch_id=batch_id,
                            correlation_id=cmd.correlation_id,
                        )

                    window_res: EvaluateBatchWindowResultDto = await workflow.execute_activity(
                        ACTIVITY_EVALUATE_DISCONNECT_WINDOW,
                        EvaluateBatchWindowRequestDto(
                            batch_id=batch_id,
                            policy_key=self._policy_key,
                            now_utc=workflow.now(),
                        ),
                        task_queue=WorkflowTaskQueue.DEFAULT.value,
                        start_to_close_timeout=timedelta(seconds=30),
                        heartbeat_timeout=timedelta(seconds=20),
                        retry_policy=standard_retry,
                        result_type=EvaluateBatchWindowResultDto,
                    )
                    if window_res.expires_at_utc is not None:
                        self._expires_at_utc = window_res.expires_at_utc

                    if window_res.decision == WindowDecisionKind.ALLOWED_NOW.value:
                        self._next_window_open_utc = None
                        self._window_closes_at_utc = window_res.window_closes_at_utc
                        window_allowed = True
                        break

                    if window_res.decision == WindowDecisionKind.EXPIRED_BEFORE_WINDOW.value:
                        return await self._finalize(
                            batch_id=batch_id,
                            policy_key=self._policy_key,
                            correlation_id=cmd.correlation_id,
                            finalization_reason=FinalizationReason.EXPIRED_BEFORE_WINDOW,
                        )

                    target_open = window_res.next_open_utc
                    self._next_window_open_utc = target_open
                    if target_open is None:
                        return await self._finalize(
                            batch_id=batch_id,
                            policy_key=self._policy_key,
                            correlation_id=cmd.correlation_id,
                            finalization_reason=FinalizationReason.EXPIRED_BEFORE_WINDOW,
                        )

                    while True:
                        if self._cancel_requested:
                            break
                        if self._payment_signals or self._hes_signals:
                            await self._drain_buffered_signals(
                                batch_id=batch_id,
                                correlation_id=cmd.correlation_id,
                            )
                            if self._should_continue_as_new():
                                await self._trigger_continue_as_new(
                                    cmd,
                                    batch_id=batch_id,
                                    dispatched_phase_complete=False,
                                )
                        now = workflow.now()
                        remaining_s = (target_open - now).total_seconds()
                        if remaining_s <= 0.0:
                            break
                        try:
                            await workflow.wait_condition(
                                lambda: (
                                    self._cancel_requested
                                    or bool(self._payment_signals)
                                    or bool(self._hes_signals)
                                ),
                                timeout=timedelta(seconds=remaining_s),
                            )
                        except TimeoutError:
                            break

                if self._cancel_requested:
                    return await self._finalize(
                        batch_id=batch_id,
                        policy_key=self._policy_key,
                        correlation_id=cmd.correlation_id,
                        finalization_reason=FinalizationReason.CANCELLED,
                        cancel_reason=self._cancel_reason,
                    )

                if not window_allowed:
                    return await self._finalize(
                        batch_id=batch_id,
                        policy_key=self._policy_key,
                        correlation_id=cmd.correlation_id,
                        finalization_reason=FinalizationReason.EXPIRED_BEFORE_WINDOW,
                    )

                # Stage 3: Per-Meter Safety, Live CIS Payment Re-Check, Outage & Relay Screening
                self._phase = DisconnectBatchPhase.PLANNING
                if self._payment_signals or self._hes_signals:
                    await self._drain_buffered_signals(
                        batch_id=batch_id,
                        correlation_id=cmd.correlation_id,
                    )
                plan_res: PlanDispatchResultDto = await workflow.execute_activity(
                    ACTIVITY_PLAN_DISCONNECT_DISPATCH,
                    PlanDispatchRequestDto(
                        batch_id=batch_id,
                        policy_key=self._policy_key,
                        correlation_id=cmd.correlation_id,
                        now_utc=workflow.now(),
                    ),
                    task_queue=WorkflowTaskQueue.DEFAULT.value,
                    start_to_close_timeout=timedelta(seconds=120),
                    heartbeat_timeout=timedelta(seconds=30),
                    retry_policy=standard_retry,
                    result_type=PlanDispatchResultDto,
                )

                # Stage 4: Multi-Transport HES Dispatch Fan-Out (per-HES rate-paced chunks)
                self._phase = DisconnectBatchPhase.DISPATCHING
                if not plan_res.groups or self._cancel_requested or self._is_expired():
                    break

                raw_results = await asyncio.gather(
                    *(
                        self._dispatch_hes_group(
                            batch_id=batch_id,
                            correlation_id=cmd.correlation_id,
                            group=group,
                            chunk_size=plan_res.chunk_size,
                        )
                        for group in plan_res.groups
                    ),
                    return_exceptions=True,
                )
                any_paused_for_window = False
                any_needs_can = False
                for group, outcome in zip(plan_res.groups, raw_results, strict=True):
                    if isinstance(outcome, BaseException):
                        workflow.logger.error(
                            "disconnect_hes_group_dispatch_failed",
                            extra={
                                "batch_id": batch_id,
                                "hes_vendor": group.hes_vendor,
                                "error": str(outcome),
                            },
                        )
                        continue
                    _async_cnt, _sync_cnt, paused_win, group_can = outcome
                    if paused_win:
                        any_paused_for_window = True
                    if group_can:
                        any_needs_can = True

                # Reconcile authoritative DB async count (avoids double-count OR lost partial-chunk counts).
                await self._reconcile_signals_and_async_count(
                    batch_id=batch_id,
                    correlation_id=cmd.correlation_id,
                )

                if any_needs_can and not self._cancel_requested and not self._is_expired():
                    await self._trigger_continue_as_new(
                        cmd,
                        batch_id=batch_id,
                        dispatched_phase_complete=False,
                    )
                if any_paused_for_window and not self._cancel_requested and not self._is_expired():
                    continue
                break

        # Stage 5: Await Asynchronous HES Callbacks & Payment/Cancel Signals until Settlement or TTL
        self._phase = DisconnectBatchPhase.AWAITING_CALLBACKS
        while self._pending_async_count > 0 and not self._cancel_requested:
            if self._hes_signals or self._payment_signals:
                await self._drain_buffered_signals(
                    batch_id=batch_id,
                    correlation_id=cmd.correlation_id,
                )
                if self._pending_async_count <= 0:
                    break
                if self._should_continue_as_new():
                    await self._trigger_continue_as_new(
                        cmd,
                        batch_id=batch_id,
                        dispatched_phase_complete=True,
                    )

            now = workflow.now()
            if self._expires_at_utc is not None:
                remaining_s = (self._expires_at_utc - now).total_seconds()
                if remaining_s <= 0.0:
                    break
                wait_timeout: timedelta | None = timedelta(seconds=remaining_s)
            else:
                wait_timeout = timedelta(hours=4)

            try:
                await workflow.wait_condition(
                    lambda: (
                        self._cancel_requested
                        or bool(self._hes_signals)
                        or bool(self._payment_signals)
                    ),
                    timeout=wait_timeout,
                )
            except TimeoutError:
                break

        # Stage 6: Finalize (TTL Expiry / Operator Cancel + Best-Effort HES Cancel + MDM Callback)
        if self._cancel_requested:
            stage6_reason = FinalizationReason.CANCELLED
        elif self._pending_async_count <= 0 and not self._is_expired():
            stage6_reason = FinalizationReason.COMPLETED
        else:
            stage6_reason = FinalizationReason.TTL_EXPIRED
        return await self._finalize(
            batch_id=batch_id,
            policy_key=self._policy_key,
            correlation_id=cmd.correlation_id,
            finalization_reason=stage6_reason,
            cancel_reason=self._cancel_reason,
        )
