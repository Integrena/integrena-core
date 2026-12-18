"""Temporal activity composition root for Credit-Driven Remote Meter Disconnection."""

from __future__ import annotations

from temporalio import activity

from audit import RawEventAuditRepositoryPort
from energy.entities.models import (
    ConsumerRepositoryPort,
    DeviceCommandRepositoryPort,
    DisconnectPolicyRepositoryPort,
    MeterAssetRepositoryPort,
    MeterEventRepositoryPort,
    MeterHesBindingRepositoryPort,
    ServicePointRepositoryPort,
)
from energy.workflows.activities.remote_disconnect._support import RemoteDisconnectSupport
from energy.workflows.activities.remote_disconnect.batch_finalizer import BatchFinalizer
from energy.workflows.activities.remote_disconnect.batch_initializer import BatchInitializer
from energy.workflows.activities.remote_disconnect.dispatch_planner import DispatchPlanner
from energy.workflows.activities.remote_disconnect.hes_dispatcher import HesChunkDispatcher
from energy.workflows.activities.remote_disconnect.signal_processor import SignalProcessor
from energy.workflows.activities.remote_disconnect.window_evaluator import WindowEvaluator
from energy.workflows.contracts import (
    ACTIVITY_DISPATCH_HES_CHUNK,
    ACTIVITY_EVALUATE_DISCONNECT_WINDOW,
    ACTIVITY_FINALIZE_DISCONNECT_BATCH,
    ACTIVITY_INIT_DISCONNECT_BATCH,
    ACTIVITY_PLAN_DISCONNECT_DISPATCH,
    ACTIVITY_PROCESS_DISCONNECT_SIGNALS,
    DispatchHesChunkRequestDto,
    DispatchHesChunkResultDto,
    EvaluateBatchWindowRequestDto,
    EvaluateBatchWindowResultDto,
    FinalizeDisconnectBatchRequestDto,
    FinalizeDisconnectBatchResultDto,
    InitializeBatchRequestDto,
    InitializeBatchResultDto,
    PlanDispatchRequestDto,
    PlanDispatchResultDto,
    ProcessSignalsBatchRequestDto,
    ProcessSignalsBatchResultDto,
)
from energy.workflows.gateways.ports import (
    CisBillingPort,
    HesDeviceCommandPort,
    MdmCommandCallbackPort,
)
from storage.ports import ObjectStoragePort
from temporal import ActivityQueueTarget, WorkflowTaskQueue, activity_tier


class RemoteDisconnectActivities:
    """Dependency-injected Temporal activity handler for Credit-Driven Remote Disconnection."""

    def __init__(
        self,
        *,
        policy_repo: DisconnectPolicyRepositoryPort,
        command_repo: DeviceCommandRepositoryPort,
        raw_event_repo: RawEventAuditRepositoryPort,
        object_storage: ObjectStoragePort,
        meter_asset_repo: MeterAssetRepositoryPort,
        meter_hes_binding_repo: MeterHesBindingRepositoryPort,
        service_point_repo: ServicePointRepositoryPort,
        consumer_repo: ConsumerRepositoryPort,
        meter_event_repo: MeterEventRepositoryPort,
        hes_command_port: HesDeviceCommandPort,
        cis_billing_port: CisBillingPort,
        mdm_callback_port: MdmCommandCallbackPort,
    ) -> None:
        support = RemoteDisconnectSupport(
            policy_repo=policy_repo,
            command_repo=command_repo,
            raw_event_repo=raw_event_repo,
            object_storage=object_storage,
            mdm_callback_port=mdm_callback_port,
        )
        self._initializer = BatchInitializer(
            support=support,
            command_repo=command_repo,
        )
        self._window_evaluator = WindowEvaluator(
            support=support,
            policy_repo=policy_repo,
            command_repo=command_repo,
        )
        self._dispatch_planner = DispatchPlanner(
            support=support,
            policy_repo=policy_repo,
            command_repo=command_repo,
            meter_asset_repo=meter_asset_repo,
            meter_hes_binding_repo=meter_hes_binding_repo,
            service_point_repo=service_point_repo,
            consumer_repo=consumer_repo,
            meter_event_repo=meter_event_repo,
            cis_billing_port=cis_billing_port,
        )
        self._hes_dispatcher = HesChunkDispatcher(
            support=support,
            command_repo=command_repo,
            meter_hes_binding_repo=meter_hes_binding_repo,
            hes_command_port=hes_command_port,
        )
        self._signal_processor = SignalProcessor(
            support=support,
            command_repo=command_repo,
        )
        self._batch_finalizer = BatchFinalizer(
            support=support,
            policy_repo=policy_repo,
            command_repo=command_repo,
            hes_command_port=hes_command_port,
            mdm_callback_port=mdm_callback_port,
        )

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_INIT_DISCONNECT_BATCH)
    async def initialize_disconnect_batch(
        self,
        req: InitializeBatchRequestDto,
    ) -> InitializeBatchResultDto:
        """Materialize a durable DeviceCommandBatch and per-meter DeviceCommands idempotently."""
        return await self._initializer.execute(req)

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_EVALUATE_DISCONNECT_WINDOW)
    async def evaluate_disconnect_window(
        self,
        req: EvaluateBatchWindowRequestDto,
    ) -> EvaluateBatchWindowResultDto:
        """Evaluate DB DisconnectPolicy & UtilityCalendarEvents for regulatory window clearance."""
        return await self._window_evaluator.execute(req)

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_PLAN_DISCONNECT_DISPATCH)
    async def evaluate_and_plan_disconnect_dispatch(
        self,
        req: PlanDispatchRequestDto,
    ) -> PlanDispatchResultDto:
        """Screen every pending meter for safety, live CIS payment, outages, and HES bindings."""
        return await self._dispatch_planner.execute(req)

    @activity_tier((WorkflowTaskQueue.DEFAULT, ActivityQueueTarget.EGRESS))
    @activity.defn(name=ACTIVITY_DISPATCH_HES_CHUNK)
    async def dispatch_hes_command_chunk(
        self,
        req: DispatchHesChunkRequestDto,
    ) -> DispatchHesChunkResultDto:
        """Dispatch one bounded Claim-Check chunk of eligible meter commands to an HES."""
        return await self._hes_dispatcher.execute(req)

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_PROCESS_DISCONNECT_SIGNALS)
    async def process_disconnect_signals_batch(
        self,
        req: ProcessSignalsBatchRequestDto,
    ) -> ProcessSignalsBatchResultDto:
        """Process micro-batched HES callback and payment-cleared Claim-Check signals."""
        return await self._signal_processor.execute(req)

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_FINALIZE_DISCONNECT_BATCH)
    async def finalize_disconnect_batch(
        self,
        req: FinalizeDisconnectBatchRequestDto,
    ) -> FinalizeDisconnectBatchResultDto:
        """Close non-terminal commands, cancel HES on expiry/cancel, and deliver final MDM callback."""
        return await self._batch_finalizer.execute(req)
