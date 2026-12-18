"""Deterministic Temporal workflows for MDM Multi-HES Historical Interval Extraction."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta

from temporalio import workflow
from temporalio.exceptions import ActivityError, TemporalError

from energy.entities.models import DeliveryMode
from energy.workflows.contracts import (
    ConsolidatedDeliverRequestDto,
    DispatchSliceRequestDto,
    DispatchSliceResultDto,
    ExtractJobProgressDto,
    ExtractJobSummaryDto,
    FinalizeExtractJobRequestDto,
    HesVendorExtractInput,
    HesVendorExtractResultDto,
    HesVendorProgressDto,
    MdmExtractWorkflowInput,
    MultiHesSlicePlanDto,
    PartialSlaPolicy,
    PlannedSliceDto,
    SliceBatchReadySignal,
    SliceDeliverRequestDto,
    SliceDeliverResultDto,
    SliceFailedSignal,
    resolve_extraction_job_status,
)
from temporal.contracts import (
    WorkflowTaskQueue,
    egress_task_queue,
    validate_temporal_payload_size,
)
from temporal.errors import build_activity_retry_policy
from temporal.registry import workflow_tier

_ACTIVITY_PLAN_SLICES = "energy.resolve_and_plan_hes_slices"
_ACTIVITY_DISPATCH_SLICE = "energy.dispatch_hes_extract_slice"
_ACTIVITY_DELIVER_SLICE = "energy.deliver_silver_slice_to_mdm"
_ACTIVITY_DELIVER_CONSOLIDATED = "energy.deliver_consolidated_batches_to_mdm"
_ACTIVITY_FINALIZE_JOB = "energy.finalize_extraction_job"

_MAX_CONCURRENT_SLICE_DISPATCHES = 16
_MAX_SLICES_PER_CHILD = 500
_PROGRESS_REPORT_MIN_INTERVAL_SECONDS = 10.0


@workflow_tier(WorkflowTaskQueue.DEFAULT)
@workflow.defn(name="energy.HesVendorExtractChildWorkflow")
class HesVendorExtractChildWorkflow:
    """Isolated per-HES Child Workflow preventing Temporal's 50K history limit on multi-HES extracts."""

    def __init__(self) -> None:
        self._hes_vendor = ""
        self._requested_by_system = ""
        self._is_streaming = True
        self._expected_slice_ids: set[str] = set()
        self._initialized = False
        self._total_slices = 0
        self._dispatched_slices = 0
        self._early_ready_signals: list[SliceBatchReadySignal] = []
        self._early_failed_signals: list[SliceFailedSignal] = []
        self._ready_batches: dict[str, SliceBatchReadySignal] = {}
        self._delivered_slice_ids: set[str] = set()
        self._delivered_batch_ids: list[str] = []
        self._failed_slices: dict[str, SliceFailedSignal] = {}
        self._timed_out_slice_ids: list[str] = []
        self._pending_streaming_deliveries: list[SliceBatchReadySignal] = []
        self._last_progress_report_at: datetime | None = None

    def _accept_ready_signal(self, signal: SliceBatchReadySignal) -> None:
        if signal.slice_id not in self._expected_slice_ids:
            return
        if signal.hes_vendor.strip().lower() != self._hes_vendor:
            return
        if (
            signal.slice_id in self._ready_batches
            or signal.slice_id in self._delivered_slice_ids
            or signal.slice_id in self._failed_slices
        ):
            return
        self._ready_batches[signal.slice_id] = signal
        self._pending_streaming_deliveries.append(signal)

    def _accept_failed_signal(self, signal: SliceFailedSignal) -> None:
        if signal.slice_id not in self._expected_slice_ids:
            return
        if (
            signal.slice_id in self._ready_batches
            or signal.slice_id in self._delivered_slice_ids
            or signal.slice_id in self._failed_slices
        ):
            return
        self._failed_slices[signal.slice_id] = signal

    @workflow.signal(name="slice_batch_ready")
    def slice_batch_ready(self, signal: SliceBatchReadySignal) -> None:
        if not self._initialized:
            self._early_ready_signals.append(signal)
            return
        self._accept_ready_signal(signal)

    @workflow.signal(name="slice_failed")
    def slice_failed(self, signal: SliceFailedSignal) -> None:
        if not self._initialized:
            self._early_failed_signals.append(signal)
            return
        self._accept_failed_signal(signal)

    @workflow.query(name="progress")
    def progress(self) -> HesVendorProgressDto:
        completed = (
            len(self._delivered_slice_ids) if self._is_streaming else len(self._ready_batches)
        )
        return HesVendorProgressDto(
            hes_vendor=self._hes_vendor,
            total_slices=self._total_slices,
            dispatched_slices=self._dispatched_slices,
            completed_slices=completed,
            failed_slices=len(self._failed_slices),
            timed_out_slices=len(self._timed_out_slice_ids),
        )

    def _all_slices_resolved(self) -> bool:
        resolved = (
            self._ready_batches.keys() | self._delivered_slice_ids | self._failed_slices.keys()
        )
        return len(resolved) >= self._total_slices

    async def _report_progress_to_parent(
        self, parent_workflow_id: str, *, force: bool = False
    ) -> None:
        if not parent_workflow_id:
            return
        now = workflow.now()
        if (
            not force
            and self._last_progress_report_at is not None
            and (now - self._last_progress_report_at).total_seconds()
            < _PROGRESS_REPORT_MIN_INTERVAL_SECONDS
        ):
            return
        self._last_progress_report_at = now
        try:
            parent_handle = workflow.get_external_workflow_handle(parent_workflow_id)
            await parent_handle.signal("hes_progress_updated", self.progress())
        except TemporalError:
            # Parent cancellation or completion must never crash an active vendor child workflow.
            return

    async def _dispatch_one_slice(
        self,
        *,
        sem: asyncio.Semaphore,
        cmd: HesVendorExtractInput,
        hes_queue: str,
        slc: PlannedSliceDto,
    ) -> None:
        async with sem:
            try:
                await workflow.execute_activity(
                    _ACTIVITY_DISPATCH_SLICE,
                    DispatchSliceRequestDto(
                        correlation_id=cmd.correlation_id,
                        slice=slc,
                        callback_url=cmd.callback_url,
                    ),
                    task_queue=hes_queue,
                    start_to_close_timeout=timedelta(minutes=2),
                    retry_policy=build_activity_retry_policy(maximum_attempts=5),
                    result_type=DispatchSliceResultDto,
                )
                self._dispatched_slices += 1
            except ActivityError as exc:
                if (
                    slc.slice_id not in self._ready_batches
                    and slc.slice_id not in self._delivered_slice_ids
                ):
                    self._failed_slices[slc.slice_id] = SliceFailedSignal(
                        slice_id=slc.slice_id,
                        error_code="HES_DISPATCH_FAILED",
                        error_detail=str(exc),
                    )

    async def _deliver_one_batch(self, correlation_id: str, signal: SliceBatchReadySignal) -> None:
        try:
            deliver_res: SliceDeliverResultDto = await workflow.execute_activity(
                _ACTIVITY_DELIVER_SLICE,
                SliceDeliverRequestDto(
                    correlation_id=correlation_id,
                    requested_by_system=self._requested_by_system,
                    slice_id=signal.slice_id,
                    batch_id=signal.batch_id,
                    silver_uri=signal.silver_uri,
                    record_count=signal.record_count,
                    payload_sha256=signal.payload_sha256,
                    hes_vendor=signal.hes_vendor,
                ),
                task_queue=WorkflowTaskQueue.BATCH.value,
                start_to_close_timeout=timedelta(minutes=5),
                retry_policy=build_activity_retry_policy(maximum_attempts=5),
                result_type=SliceDeliverResultDto,
            )
            if deliver_res.delivered:
                self._delivered_slice_ids.add(signal.slice_id)
                self._delivered_batch_ids.append(deliver_res.batch_id)
            else:
                self._ready_batches.pop(signal.slice_id, None)
                self._failed_slices[signal.slice_id] = SliceFailedSignal(
                    slice_id=signal.slice_id,
                    error_code="MDM_DELIVERY_REJECTED",
                    error_detail="MDM delivery returned delivered=False",
                )
        except ActivityError as exc:
            self._ready_batches.pop(signal.slice_id, None)
            self._failed_slices[signal.slice_id] = SliceFailedSignal(
                slice_id=signal.slice_id,
                error_code="MDM_DELIVERY_FAILED",
                error_detail=str(exc),
            )

    @workflow.run
    async def run(self, cmd: HesVendorExtractInput) -> HesVendorExtractResultDto:
        self._hes_vendor = cmd.hes_vendor.strip().lower()
        self._requested_by_system = cmd.requested_by_system.strip().lower()
        self._is_streaming = cmd.delivery_mode == DeliveryMode.STREAMING.value
        self._expected_slice_ids = {s.slice_id for s in cmd.slices}
        self._total_slices = len(cmd.slices)
        self._initialized = True

        # Drain any signals that arrived before run() bound expected_slice_ids.
        for early_ready in self._early_ready_signals:
            self._accept_ready_signal(early_ready)
        self._early_ready_signals.clear()
        for early_failed in self._early_failed_signals:
            self._accept_failed_signal(early_failed)
        self._early_failed_signals.clear()

        hes_queue = egress_task_queue(self._hes_vendor)

        # 1. Dispatch slices with bounded concurrency on this vendor's rate-limited queue.
        sem = asyncio.Semaphore(_MAX_CONCURRENT_SLICE_DISPATCHES)
        if cmd.slices:
            await asyncio.gather(
                *(
                    self._dispatch_one_slice(sem=sem, cmd=cmd, hes_queue=hes_queue, slc=slc)
                    for slc in cmd.slices
                )
            )
        await self._report_progress_to_parent(cmd.parent_workflow_id, force=True)

        # 2. Park durably awaiting async HES Bronze->Silver signals using ONE deadline timer
        #    (avoids +2N timer start/cancel history churn on every streaming signal).
        is_streaming = self._is_streaming
        deadline_task: asyncio.Task[None] = asyncio.create_task(
            workflow.sleep(max(1, cmd.sla_timeout_seconds))
        )
        try:
            while not self._all_slices_resolved() and not deadline_task.done():
                wait_task: asyncio.Task[None] = asyncio.create_task(
                    workflow.wait_condition(
                        lambda: (
                            self._all_slices_resolved()
                            or (is_streaming and bool(self._pending_streaming_deliveries))
                        )
                    )
                )
                done, _ = await workflow.wait(
                    (wait_task, deadline_task),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not wait_task.done():
                    wait_task.cancel()

                if is_streaming and self._pending_streaming_deliveries:
                    to_deliver = list(self._pending_streaming_deliveries)
                    self._pending_streaming_deliveries.clear()
                    for ready_sig in to_deliver:
                        await self._deliver_one_batch(cmd.correlation_id, ready_sig)
                    await self._report_progress_to_parent(cmd.parent_workflow_id)

                if deadline_task in done:
                    break
        finally:
            if not deadline_task.done():
                deadline_task.cancel()

        # Drain any remaining streaming deliveries; in CONSOLIDATED mode return ready batches to parent.
        if is_streaming and self._pending_streaming_deliveries:
            to_deliver = list(self._pending_streaming_deliveries)
            self._pending_streaming_deliveries.clear()
            for ready_sig in to_deliver:
                await self._deliver_one_batch(cmd.correlation_id, ready_sig)

        self._timed_out_slice_ids = [
            slc.slice_id
            for slc in cmd.slices
            if slc.slice_id not in self._ready_batches
            and slc.slice_id not in self._delivered_slice_ids
            and slc.slice_id not in self._failed_slices
        ]
        ordered_ready = [
            self._ready_batches[slc.slice_id]
            for slc in cmd.slices
            if slc.slice_id in self._ready_batches and slc.slice_id not in self._failed_slices
        ]
        completed_count = len(self._delivered_slice_ids) if is_streaming else len(ordered_ready)

        await self._report_progress_to_parent(cmd.parent_workflow_id, force=True)

        return HesVendorExtractResultDto(
            hes_vendor=self._hes_vendor,
            total_slices=self._total_slices,
            completed_slices=completed_count,
            failed_slices=len(self._failed_slices),
            timed_out_slices=len(self._timed_out_slice_ids),
            delivered_batch_ids=list(self._delivered_batch_ids),
            ready_batches=ordered_ready if not is_streaming else [],
            failed_slice_ids=sorted(self._failed_slices.keys()),
            timed_out_slice_ids=list(self._timed_out_slice_ids),
        )


@workflow_tier(
    WorkflowTaskQueue.DEFAULT,
    required_activities=(_ACTIVITY_PLAN_SLICES, _ACTIVITY_FINALIZE_JOB),
)
@workflow.defn(name="energy.MdmHesExtractWorkflow")
class MdmHesExtractWorkflow:
    """Parent scatter-gather orchestrator spawning 1+ sharded HesVendorExtractChildWorkflow per HES."""

    def __init__(self) -> None:
        self._correlation_id = ""
        self._vendor_progress: dict[str, HesVendorProgressDto] = {}

    @workflow.signal(name="hes_progress_updated")
    def hes_progress_updated(self, update: HesVendorProgressDto) -> None:
        self._vendor_progress[update.hes_vendor] = update

    @workflow.query(name="progress")
    def progress(self) -> ExtractJobProgressDto:
        return ExtractJobProgressDto(
            correlation_id=self._correlation_id,
            total_slices=sum(v.total_slices for v in self._vendor_progress.values()),
            dispatched_slices=sum(v.dispatched_slices for v in self._vendor_progress.values()),
            completed_slices=sum(v.completed_slices for v in self._vendor_progress.values()),
            failed_slices=sum(v.failed_slices for v in self._vendor_progress.values()),
            timed_out_slices=sum(v.timed_out_slices for v in self._vendor_progress.values()),
            vendors=dict(self._vendor_progress),
        )

    @workflow.run
    async def run(self, cmd: MdmExtractWorkflowInput) -> ExtractJobSummaryDto:
        correlation_id = cmd.correlation_id.strip()
        requested_by_system = cmd.requested_by_system.strip().lower()
        self._correlation_id = correlation_id

        plan: MultiHesSlicePlanDto = await workflow.execute_activity(
            _ACTIVITY_PLAN_SLICES,
            cmd,
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(minutes=5),
            heartbeat_timeout=timedelta(seconds=30),
            retry_policy=build_activity_retry_policy(maximum_attempts=3),
            result_type=MultiHesSlicePlanDto,
        )

        parent_wf_id = workflow.info().workflow_id
        child_specs: list[tuple[str, list[PlannedSliceDto], str]] = []
        for group in plan.vendor_groups:
            self._vendor_progress[group.hes_vendor] = HesVendorProgressDto(
                hes_vendor=group.hes_vendor,
                total_slices=len(group.slices),
                dispatched_slices=0,
                completed_slices=0,
                failed_slices=0,
                timed_out_slices=0,
            )
            if len(group.slices) <= _MAX_SLICES_PER_CHILD:
                child_specs.append(
                    (group.hes_vendor, group.slices, f"{correlation_id}:hes:{group.hes_vendor}")
                )
            else:
                for shard_idx, start in enumerate(
                    range(0, len(group.slices), _MAX_SLICES_PER_CHILD)
                ):
                    shard_slices = group.slices[start : start + _MAX_SLICES_PER_CHILD]
                    child_specs.append(
                        (
                            group.hes_vendor,
                            shard_slices,
                            f"{correlation_id}:hes:{group.hes_vendor}:shard:{shard_idx}",
                        )
                    )

        child_tasks = [
            workflow.execute_child_workflow(
                HesVendorExtractChildWorkflow.run,
                HesVendorExtractInput(
                    parent_workflow_id=parent_wf_id,
                    job_id=plan.job_id,
                    correlation_id=correlation_id,
                    requested_by_system=requested_by_system,
                    hes_vendor=vendor,
                    slices=shard_slices,
                    delivery_mode=cmd.delivery_mode,
                    sla_timeout_seconds=cmd.sla_timeout_seconds,
                    callback_url=cmd.callback_url,
                ),
                id=child_id,
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            for vendor, shard_slices, child_id in child_specs
        ]

        raw_results = (
            await asyncio.gather(*child_tasks, return_exceptions=True) if child_tasks else []
        )
        vendor_results: list[HesVendorExtractResultDto] = []
        for (vendor, shard_slices, _child_id), res in zip(child_specs, raw_results, strict=True):
            if isinstance(res, BaseException):
                if not isinstance(res, Exception):
                    # Never swallow asyncio.CancelledError or system-level BaseExceptions.
                    raise res
                vendor_results.append(
                    HesVendorExtractResultDto(
                        hes_vendor=vendor,
                        total_slices=len(shard_slices),
                        completed_slices=0,
                        failed_slices=len(shard_slices),
                        timed_out_slices=0,
                        failed_slice_ids=[s.slice_id for s in shard_slices],
                    )
                )
            else:
                vendor_results.append(res)

        total_slices = sum(r.total_slices for r in vendor_results)
        completed_slices = sum(r.completed_slices for r in vendor_results)
        failed_slices = sum(r.failed_slices for r in vendor_results)
        timed_out_slices = sum(r.timed_out_slices for r in vendor_results)
        all_failed_ids = [sid for r in vendor_results for sid in r.failed_slice_ids]
        all_timed_out_ids = [sid for r in vendor_results for sid in r.timed_out_slice_ids]

        # True Multi-HES CONSOLIDATED delivery: parent coordinates delivery once all children finish.
        if cmd.delivery_mode == DeliveryMode.CONSOLIDATED.value:
            all_ready = [batch for r in vendor_results for batch in r.ready_batches]
            has_incomplete = (failed_slices + timed_out_slices) > 0
            if has_incomplete and cmd.partial_sla_policy == PartialSlaPolicy.FAIL_ON_PARTIAL.value:
                all_failed_ids.extend(b.slice_id for b in all_ready)
                failed_slices += len(all_ready)
                completed_slices = 0
            elif all_ready:
                # Chunk consolidated payload if needed to guarantee Claim-Check <= 1.5 MB wire size.
                delivered_ids: set[str] = set()
                chunk_size = 500
                for start in range(0, len(all_ready), chunk_size):
                    batch_chunk = all_ready[start : start + chunk_size]
                    req_dto = ConsolidatedDeliverRequestDto(
                        correlation_id=correlation_id,
                        requested_by_system=requested_by_system,
                        job_id=plan.job_id,
                        batches=batch_chunk,
                    )
                    size_check = validate_temporal_payload_size(req_dto)
                    if size_check.is_err:
                        # Fall back to single-batch activities when chunk metadata exceeds ceiling.
                        for single in batch_chunk:
                            try:
                                s_res: SliceDeliverResultDto = await workflow.execute_activity(
                                    _ACTIVITY_DELIVER_SLICE,
                                    SliceDeliverRequestDto(
                                        correlation_id=correlation_id,
                                        requested_by_system=requested_by_system,
                                        slice_id=single.slice_id,
                                        batch_id=single.batch_id,
                                        silver_uri=single.silver_uri,
                                        record_count=single.record_count,
                                        payload_sha256=single.payload_sha256,
                                        hes_vendor=single.hes_vendor,
                                    ),
                                    task_queue=WorkflowTaskQueue.BATCH.value,
                                    start_to_close_timeout=timedelta(minutes=5),
                                    retry_policy=build_activity_retry_policy(maximum_attempts=5),
                                    result_type=SliceDeliverResultDto,
                                )
                                if s_res.delivered:
                                    delivered_ids.add(s_res.slice_id)
                            except ActivityError:
                                continue
                        continue

                    try:
                        delivered_results: list[
                            SliceDeliverResultDto
                        ] = await workflow.execute_activity(
                            _ACTIVITY_DELIVER_CONSOLIDATED,
                            req_dto,
                            task_queue=WorkflowTaskQueue.BATCH.value,
                            start_to_close_timeout=timedelta(minutes=10),
                            heartbeat_timeout=timedelta(seconds=60),
                            retry_policy=build_activity_retry_policy(maximum_attempts=5),
                            result_type=list[SliceDeliverResultDto],
                        )
                        for r in delivered_results:
                            if r.delivered:
                                delivered_ids.add(r.slice_id)
                    except ActivityError:
                        continue

                completed_slices = len(delivered_ids)
                undelivered = [b.slice_id for b in all_ready if b.slice_id not in delivered_ids]
                all_failed_ids.extend(undelivered)
                failed_slices += len(undelivered)

        final_status = resolve_extraction_job_status(
            total_slices=total_slices,
            completed_slices=completed_slices,
            failed_slices=failed_slices,
            timed_out_slices=timed_out_slices,
        ).value

        await workflow.execute_activity(
            _ACTIVITY_FINALIZE_JOB,
            FinalizeExtractJobRequestDto(
                job_id=plan.job_id,
                correlation_id=correlation_id,
                total_slices=total_slices,
                completed_slices=completed_slices,
                failed_slices=failed_slices,
                timed_out_slices=timed_out_slices,
                failed_slice_ids=sorted(set(all_failed_ids)),
                timed_out_slice_ids=sorted(set(all_timed_out_ids)),
            ),
            task_queue=WorkflowTaskQueue.DEFAULT.value,
            start_to_close_timeout=timedelta(minutes=2),
            retry_policy=build_activity_retry_policy(maximum_attempts=5),
        )

        return ExtractJobSummaryDto(
            job_id=plan.job_id,
            correlation_id=correlation_id,
            status=final_status,
            total_slices=total_slices,
            completed_slices=completed_slices,
            failed_slices=failed_slices,
            timed_out_slices=timed_out_slices,
            unmapped_meter_count=plan.unmapped_meter_count,
            vendor_results=vendor_results,
        )
