"""Shared port fakes, builders, and worker harness for RemoteDisconnectBatchWorkflow tests."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime

from temporalio.client import Client

from delivery_ledger import DeliveryReceipt, DeliveryTransport
from energy.entities.models import (
    CommandTransport,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectPolicy,
    DisconnectReasonCode,
    HappyHourBlackout,
    HesDispatchMode,
    HesVendor,
    MeterAsset,
    MeterHesBinding,
    MeterLifecycleStatus,
)
from energy.logic.rules import MeterBillingStatusSnapshot
from energy.workflows.activities import RemoteDisconnectActivities
from energy.workflows.definitions import ENERGY_PASSTHROUGH_MODULES
from energy.workflows.gateways.ports import (
    HesCommandCancelResult,
    HesCommandDispatchResult,
)
from seedwork import DomainError, Result, TransientError
from temporal import (
    WorkflowCatalog,
    build_default_worker,
    build_egress_worker,
)

from ._fakes import InMemoryMeterAssetRepo, InMemoryMeterEventRepo, InMemoryObjectStorage
from ._remote_disconnect_repos import (
    InMemoryConsumerRepo,
    InMemoryDeviceCommandRepo,
    InMemoryHesBindingRepo,
    InMemoryPolicyRepo,
    InMemoryRawEventRepo,
    InMemoryServicePointRepo,
)


@contextlib.asynccontextmanager
async def run_disconnect_workers(
    client: Client,
    catalog: WorkflowCatalog,
    activities: RemoteDisconnectActivities,
    *,
    egress_vendors: Sequence[str] = ("landis_gyr", "itron"),
) -> AsyncIterator[None]:
    async with contextlib.AsyncExitStack() as stack:
        await stack.enter_async_context(
            build_default_worker(
                client=client,
                workflow_catalog=catalog,
                activity_handlers=(activities,),
                passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
            )
        )
        for vendor in egress_vendors:
            await stack.enter_async_context(
                build_egress_worker(
                    client=client,
                    connection_slug=vendor,
                    activity_handlers=(activities,),
                    passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
                )
            )
        yield


class FakeHesCommandPort:
    def __init__(
        self,
        *,
        mode: HesDispatchMode = HesDispatchMode.SYNC_TERMINAL,
        transport: CommandTransport = CommandTransport.REST,
    ) -> None:
        self.mode = mode
        self.transport = transport
        self.dispatched: list[DeviceCommand] = []
        self.cancelled: list[tuple[str, str]] = []

    async def dispatch_device_command(
        self,
        *,
        batch_id: str,
        command: DeviceCommand,
        hes_vendor: str,
        hes_device_id: str,
        hes_connection_id: str | None,
        command_type: DeviceCommandType,
        correlation_id: str,
        expires_at_utc: datetime,
    ) -> Result[HesCommandDispatchResult, DomainError]:
        _ = (batch_id, hes_device_id, command_type, correlation_id, expires_at_utc)
        self.dispatched.append(command)
        now = datetime.now(UTC)
        if self.mode is HesDispatchMode.SYNC_TERMINAL:
            return Result.ok(
                HesCommandDispatchResult(
                    hes_vendor=hes_vendor,
                    hes_connection_id=hes_connection_id,
                    hes_transport=self.transport,
                    hes_command_id=f"hes-{command.meter_serial}",
                    dispatch_mode=HesDispatchMode.SYNC_TERMINAL,
                    dispatched_at_utc=now,
                    terminal_status=DeviceCommandStatus.SUCCEEDED,
                    outcome_reason_code=DisconnectReasonCode.HES_DISCONNECTED,
                    outcome_detail="Meter contactor opened synchronously",
                    delivery_ledger_id=f"ig_dlv_{len(self.dispatched):04d}",
                )
            )
        return Result.ok(
            HesCommandDispatchResult(
                hes_vendor=hes_vendor,
                hes_connection_id=hes_connection_id,
                hes_transport=self.transport,
                hes_command_id=f"hes-async-{command.meter_serial}",
                dispatch_mode=HesDispatchMode.ASYNC_ACCEPTED,
                dispatched_at_utc=now,
                delivery_ledger_id=f"ig_dlv_{len(self.dispatched):04d}",
            )
        )

    async def cancel_device_command(
        self,
        *,
        batch_id: str,
        command: DeviceCommand,
        reason: str,
        correlation_id: str,
    ) -> Result[HesCommandCancelResult, DomainError]:
        _ = (batch_id, correlation_id)
        self.cancelled.append((command.id, reason))
        return Result.ok(
            HesCommandCancelResult(
                hes_vendor=command.hes_vendor or "landis_gyr",
                hes_command_id=command.hes_command_id or command.id,
                cancelled=True,
                detail="Cancelled",
            )
        )


class FakeCisBillingPort:
    def __init__(
        self,
        snapshots: dict[str, MeterBillingStatusSnapshot] | None = None,
        *,
        fail: bool = False,
    ) -> None:
        self._snapshots = snapshots or {}
        self.fail = fail

    async def fetch_billing_status(
        self,
        account_numbers: tuple[str, ...],
        *,
        correlation_id: str,
    ) -> Result[dict[str, MeterBillingStatusSnapshot], DomainError]:
        _ = correlation_id
        if self.fail:
            return Result.fail(TransientError(code="CIS_DOWN", message="CIS unreachable"))
        return Result.ok(
            {acct: self._snapshots[acct] for acct in account_numbers if acct in self._snapshots}
        )


class FakeMdmCallbackPort:
    def __init__(self) -> None:
        self.deliveries: list[tuple[str, str, tuple[DeviceCommand, ...]]] = []

    async def deliver_command_callback(
        self,
        *,
        batch: DeviceCommandBatch,
        commands: tuple[DeviceCommand, ...],
        event_kind: str,
        idempotency_key: str,
        correlation_id: str,
    ) -> Result[DeliveryReceipt, DomainError]:
        _ = (batch, correlation_id)
        self.deliveries.append((event_kind, idempotency_key, commands))
        return Result.ok(
            DeliveryReceipt(
                delivery_ledger_id=f"ig_dlv_cb_{len(self.deliveries):04d}",
                idempotency_key=idempotency_key,
                target_system=batch.source_system,
                transport=DeliveryTransport.REST,
                http_status_code=200,
                external_ack_id=f"mdm-ack-{len(self.deliveries)}",
            )
        )


def open_policy(
    *,
    happy_hours: Sequence[HappyHourBlackout] = (),
    require_payment_recheck: bool = True,
    cancel_hes_on_expiry: bool = True,
) -> DisconnectPolicy:
    return DisconnectPolicy.create(
        policy_key="credit_disconnect_default",
        iana_timezone="UTC",
        allowed_weekdays=(0, 1, 2, 3, 4, 5, 6),
        allowed_window_start_local="00:00",
        allowed_window_end_local="23:59",
        friday_cutoff_local=None,
        happy_hour_blackouts=happy_hours,
        require_payment_recheck=require_payment_recheck,
        cancel_hes_on_expiry=cancel_hes_on_expiry,
    ).unwrap()


def make_asset(
    serial: str,
    *,
    sp_code: str = "SP-1",
    has_relay: bool = True,
    status: MeterLifecycleStatus = MeterLifecycleStatus.ENERGIZED,
) -> MeterAsset:
    return MeterAsset.create(
        meter_serial=serial,
        iana_timezone="UTC",
        effective_from_utc=datetime(2025, 1, 1, tzinfo=UTC),
        service_point_code=sp_code,
        has_disconnect_relay=has_relay,
        lifecycle_status=status,
    ).unwrap()


def make_binding(serial: str, vendor: str = HesVendor.LANDIS_GYR.value) -> MeterHesBinding:
    return MeterHesBinding.create(
        meter_serial=serial,
        hes_vendor=vendor,
        hes_endpoint_key=f"{vendor}-1",
        hes_device_id=f"DEV-{serial}",
    ).unwrap()


def build_disconnect_activities(
    *,
    policy_repo: InMemoryPolicyRepo | None = None,
    command_repo: InMemoryDeviceCommandRepo | None = None,
    raw_event_repo: InMemoryRawEventRepo | None = None,
    object_storage: InMemoryObjectStorage | None = None,
    meter_asset_repo: InMemoryMeterAssetRepo | None = None,
    meter_hes_binding_repo: InMemoryHesBindingRepo | None = None,
    service_point_repo: InMemoryServicePointRepo | None = None,
    consumer_repo: InMemoryConsumerRepo | None = None,
    meter_event_repo: InMemoryMeterEventRepo | None = None,
    hes_command_port: FakeHesCommandPort | None = None,
    cis_billing_port: FakeCisBillingPort | None = None,
    mdm_callback_port: FakeMdmCallbackPort | None = None,
) -> RemoteDisconnectActivities:
    return RemoteDisconnectActivities(
        policy_repo=policy_repo if policy_repo is not None else InMemoryPolicyRepo(open_policy()),
        command_repo=command_repo if command_repo is not None else InMemoryDeviceCommandRepo(),
        raw_event_repo=raw_event_repo if raw_event_repo is not None else InMemoryRawEventRepo(),
        object_storage=object_storage if object_storage is not None else InMemoryObjectStorage(),
        meter_asset_repo=(
            meter_asset_repo if meter_asset_repo is not None else InMemoryMeterAssetRepo()
        ),
        meter_hes_binding_repo=(
            meter_hes_binding_repo
            if meter_hes_binding_repo is not None
            else InMemoryHesBindingRepo()
        ),
        service_point_repo=(
            service_point_repo if service_point_repo is not None else InMemoryServicePointRepo()
        ),
        consumer_repo=consumer_repo if consumer_repo is not None else InMemoryConsumerRepo(),
        meter_event_repo=(
            meter_event_repo if meter_event_repo is not None else InMemoryMeterEventRepo()
        ),
        hes_command_port=(
            hes_command_port if hes_command_port is not None else FakeHesCommandPort()
        ),
        cis_billing_port=(
            cis_billing_port if cis_billing_port is not None else FakeCisBillingPort()
        ),
        mdm_callback_port=(
            mdm_callback_port if mdm_callback_port is not None else FakeMdmCallbackPort()
        ),
    )
