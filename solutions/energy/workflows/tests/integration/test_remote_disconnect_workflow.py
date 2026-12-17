"""Temporal time-skipping & Replayer integration tests for RemoteDisconnectBatchWorkflow."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
from collections.abc import AsyncIterator, Mapping, Sequence
from datetime import UTC, date, datetime, timedelta

import pytest
from temporalio.client import Client
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment

from audit import RawEventAudit, RawEventStatus
from delivery_ledger import DeliveryReceipt, DeliveryTransport
from energy_canonical import (
    CalendarEventKind,
    CommandResponseMode,
    CommandTransport,
    Consumer,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandBatchStatus,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectPolicy,
    DisconnectReasonCode,
    GridTopology,
    HappyHourBlackout,
    HesDispatchMode,
    HesVendor,
    MeterAsset,
    MeterBillingStatusSnapshot,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
    MeterHesBinding,
    MeterLifecycleStatus,
    ServicePoint,
    UtilityCalendarEvent,
)
from energy_connectors.ports import (
    HesCommandCancelResult,
    HesCommandDispatchResult,
)
from energy_workflows.activities import RemoteDisconnectActivities
from energy_workflows.contracts import (
    CancelDisconnectBatchSignal,
    DispatchHesChunkRequestDto,
    FinalizationReason,
    FinalizeDisconnectBatchRequestDto,
    HesCommandResultSignal,
    InitializeBatchRequestDto,
    PaymentClearedSignal,
    ProcessSignalsBatchRequestDto,
    RemoteDisconnectBatchInput,
)
from energy_workflows.workflows import (
    ENERGY_PASSTHROUGH_MODULES,
    RemoteDisconnectBatchWorkflow,
)
from seedwork import ConflictError, DomainError, JsonDict, Result, TransientError
from temporal import (
    WorkflowCatalog,
    WorkflowTaskQueue,
    build_default_worker,
    build_egress_worker,
    replay_workflow_history_json,
)

from .._fakes import InMemoryMeterAssetRepo, InMemoryMeterEventRepo, InMemoryObjectStorage


@contextlib.asynccontextmanager
async def _run_disconnect_workers(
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


class _InMemoryPolicyRepo:
    def __init__(
        self,
        policy: DisconnectPolicy | None = None,
        events: Sequence[UtilityCalendarEvent] = (),
    ) -> None:
        self._policies: dict[str, DisconnectPolicy] = {}
        if policy is not None:
            self._policies[policy.policy_key] = policy
        self._events: dict[str, UtilityCalendarEvent] = {e.id: e for e in events}

    async def get_policy(
        self, policy_key: str = "credit_disconnect_default"
    ) -> DisconnectPolicy | None:
        return self._policies.get(policy_key.strip().lower())

    async def save_policy(self, policy: DisconnectPolicy) -> Result[DisconnectPolicy, DomainError]:
        self._policies[policy.policy_key] = policy
        return Result.ok(policy)

    async def list_calendar_events(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        active_only: bool = True,
    ) -> tuple[UtilityCalendarEvent, ...]:
        out: list[UtilityCalendarEvent] = []
        for ev in self._events.values():
            if active_only and not ev.is_active:
                continue
            if start_date is not None and ev.event_date < start_date:
                continue
            if end_date is not None and ev.event_date > end_date:
                continue
            out.append(ev)
        return tuple(sorted(out, key=lambda e: (e.event_date, e.id)))

    async def save_calendar_event(
        self, event: UtilityCalendarEvent
    ) -> Result[UtilityCalendarEvent, DomainError]:
        self._events[event.id] = event
        return Result.ok(event)

    async def delete_calendar_event(self, event_id: str) -> Result[bool, DomainError]:
        return Result.ok(self._events.pop(event_id, None) is not None)


class _InMemoryDeviceCommandRepo:
    def __init__(self) -> None:
        self.batches: dict[str, DeviceCommandBatch] = {}
        self.commands: dict[str, DeviceCommand] = {}

    async def get_batch_by_id(self, batch_id: str) -> DeviceCommandBatch | None:
        return self.batches.get(batch_id)

    async def get_batches_by_ids(self, batch_ids: Sequence[str]) -> tuple[DeviceCommandBatch, ...]:
        return tuple(self.batches[b] for b in batch_ids if b in self.batches)

    async def get_batch_by_external_id(
        self, *, source_system: str, external_batch_id: str
    ) -> DeviceCommandBatch | None:
        for b in self.batches.values():
            if b.source_system == source_system and b.external_batch_id == external_batch_id:
                return b
        return None

    async def get_batch_by_workflow_id(
        self, temporal_workflow_id: str
    ) -> DeviceCommandBatch | None:
        for b in self.batches.values():
            if b.temporal_workflow_id == temporal_workflow_id:
                return b
        return None

    async def save_batch(
        self, batch: DeviceCommandBatch
    ) -> Result[DeviceCommandBatch, DomainError]:
        self.batches[batch.id] = batch
        return Result.ok(batch)

    async def create_batch_with_commands(
        self,
        batch: DeviceCommandBatch,
        commands: Sequence[DeviceCommand],
    ) -> Result[tuple[DeviceCommandBatch, tuple[DeviceCommand, ...]], DomainError]:
        self.batches[batch.id] = batch
        for cmd in commands:
            self.commands[cmd.id] = cmd
        return Result.ok((batch, tuple(commands)))

    async def save_commands(
        self, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommand, ...], DomainError]:
        for cmd in commands:
            self.commands[cmd.id] = cmd
        return Result.ok(tuple(commands))

    async def get_command_by_id(self, command_id: str) -> DeviceCommand | None:
        return self.commands.get(command_id)

    async def get_commands_by_ids(self, command_ids: Sequence[str]) -> tuple[DeviceCommand, ...]:
        return tuple(self.commands[cid] for cid in command_ids if cid in self.commands)

    async def get_command_by_hes_command_id(
        self, *, hes_vendor: str, hes_command_id: str
    ) -> DeviceCommand | None:
        for c in self.commands.values():
            if c.hes_vendor == hes_vendor and c.hes_command_id == hes_command_id:
                return c
        return None

    async def list_commands_by_batch(
        self,
        batch_id: str,
        *,
        limit: int = 5000,
        offset: int = 0,
    ) -> tuple[DeviceCommand, ...]:
        rows = sorted(
            (c for c in self.commands.values() if c.batch_id == batch_id),
            key=lambda c: c.id,
        )
        return tuple(rows[offset : offset + limit])

    async def list_commands_by_batch_and_status(
        self,
        batch_id: str,
        statuses: Sequence[DeviceCommandStatus],
        *,
        limit: int = 5000,
        offset: int = 0,
    ) -> tuple[DeviceCommand, ...]:
        allowed = set(statuses)
        rows = sorted(
            (c for c in self.commands.values() if c.batch_id == batch_id and c.status in allowed),
            key=lambda c: c.id,
        )
        return tuple(rows[offset : offset + limit])

    async def list_pending_commands_for_hes(
        self,
        batch_id: str,
        *,
        hes_vendor: str,
        hes_connection_id: str | None = None,
        limit: int = 50,
    ) -> tuple[DeviceCommand, ...]:
        rows = sorted(
            (
                c
                for c in self.commands.values()
                if c.batch_id == batch_id
                and c.hes_vendor == hes_vendor
                and c.hes_connection_id == hes_connection_id
                and c.status in (DeviceCommandStatus.PENDING, DeviceCommandStatus.WAITING_WINDOW)
            ),
            key=lambda c: c.id,
        )
        return tuple(rows[:limit])

    async def list_commands_by_batch_and_accounts(
        self, batch_id: str, account_numbers: Sequence[str]
    ) -> tuple[DeviceCommand, ...]:
        accts = set(account_numbers)
        return tuple(
            c
            for c in self.commands.values()
            if c.batch_id == batch_id and c.account_number in accts and not c.is_terminal
        )

    async def count_commands_by_status(self, batch_id: str) -> Mapping[DeviceCommandStatus, int]:
        counts: dict[DeviceCommandStatus, int] = {}
        for c in self.commands.values():
            if c.batch_id == batch_id:
                counts[c.status] = counts.get(c.status, 0) + 1
        return counts

    async def list_active_commands_by_account(
        self, account_number: str
    ) -> tuple[DeviceCommand, ...]:
        return tuple(
            c
            for c in self.commands.values()
            if c.account_number == account_number and not c.is_terminal
        )


class _InMemoryRawEventRepo:
    def __init__(self) -> None:
        self.events: dict[str, RawEventAudit] = {}

    def seed_json(
        self, event_id: str, payload: JsonDict, *, received_at: datetime
    ) -> RawEventAudit:
        raw_bytes = json.dumps(payload).encode("utf-8")
        ev = RawEventAudit.received(
            event_id=event_id,
            source_system=str(payload.get("source_system") or "oracle_mdm"),
            event_type="meter.remote_disconnect",
            payload_sha256=hashlib.sha256(raw_bytes).hexdigest(),
            payload_bytes=len(raw_bytes),
            received_at_utc=received_at,
            request_payload_json=payload,
        ).unwrap()
        self.events[ev.id] = ev
        return ev

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return self.events.get(event_id)

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        _ = payload_sha256
        return None

    async def get_by_dedup_key(
        self, *, source_system: str, event_type: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        _ = (source_system, event_type, external_dedup_key)
        return None

    async def get_by_source_and_dedup_key(
        self, *, source_system: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        _ = (source_system, external_dedup_key)
        return None

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        self.events[event.id] = event
        return Result.ok(event)


class _InMemoryHesBindingRepo:
    def __init__(self, bindings: Sequence[MeterHesBinding] = ()) -> None:
        self._by_serial: dict[str, MeterHesBinding] = {b.meter_serial: b for b in bindings}

    async def get_by_serial(self, meter_serial: str) -> MeterHesBinding | None:
        return self._by_serial.get(meter_serial)

    async def get_by_serials(self, meter_serials: Sequence[str]) -> Mapping[str, MeterHesBinding]:
        return {s: self._by_serial[s] for s in meter_serials if s in self._by_serial}

    async def list_by_hes(
        self,
        hes_vendor: str,
        hes_endpoint_key: str | None = None,
        *,
        limit: int = 5000,
        after_id: str | None = None,
    ) -> Sequence[MeterHesBinding]:
        _ = (hes_vendor, hes_endpoint_key, limit, after_id)
        return tuple(self._by_serial.values())

    async def upsert(self, binding: MeterHesBinding) -> Result[MeterHesBinding, DomainError]:
        self._by_serial[binding.meter_serial] = binding
        return Result.ok(binding)


class _InMemoryServicePointRepo:
    def __init__(self, sps: Sequence[ServicePoint] = ()) -> None:
        self._by_code: dict[str, ServicePoint] = {sp.service_point_code: sp for sp in sps}

    async def get_by_id(self, service_point_id: str) -> ServicePoint | None:
        _ = service_point_id
        return None

    async def get_by_code(self, service_point_code: str) -> ServicePoint | None:
        return self._by_code.get(service_point_code)

    async def get_by_codes(self, service_point_codes: Sequence[str]) -> Mapping[str, ServicePoint]:
        return {c: self._by_code[c] for c in service_point_codes if c in self._by_code}

    async def upsert(self, service_point: ServicePoint) -> Result[ServicePoint, DomainError]:
        self._by_code[service_point.service_point_code] = service_point
        return Result.ok(service_point)


class _InMemoryConsumerRepo:
    def __init__(self, consumers: Sequence[Consumer] = ()) -> None:
        self._by_acct: dict[str, Consumer] = {c.account_number: c for c in consumers}

    async def get_by_id(self, consumer_id: str) -> Consumer | None:
        _ = consumer_id
        return None

    async def get_by_account_number(self, account_number: str) -> Consumer | None:
        return self._by_acct.get(account_number)

    async def get_by_account_numbers(
        self, account_numbers: Sequence[str]
    ) -> Mapping[str, Consumer]:
        return {a: self._by_acct[a] for a in account_numbers if a in self._by_acct}

    async def upsert(self, consumer: Consumer) -> Result[Consumer, DomainError]:
        self._by_acct[consumer.account_number] = consumer
        return Result.ok(consumer)


class _FakeHesCommandPort:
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


class _FakeCisBillingPort:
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


class _FakeMdmCallbackPort:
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


def _open_policy(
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


def _make_asset(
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


def _make_binding(serial: str, vendor: str = HesVendor.LANDIS_GYR.value) -> MeterHesBinding:
    return MeterHesBinding.create(
        meter_serial=serial,
        hes_vendor=vendor,
        hes_endpoint_key=f"{vendor}-1",
        hes_device_id=f"DEV-{serial}",
    ).unwrap()


@pytest.mark.narrow_integration
async def test_sync_rest_hes_completes_with_aggregated_callback() -> None:
    policy_repo = _InMemoryPolicyRepo(_open_policy())
    cmd_repo = _InMemoryDeviceCommandRepo()
    raw_repo = _InMemoryRawEventRepo()
    now_wall = datetime.now(UTC) - timedelta(minutes=5)
    raw_repo.seed_json(
        "ig_raw_sync_1",
        {
            "batch_id": "MDM-SYNC-1",
            "source_system": "oracle_mdm",
            "response_mode": "AGGREGATED_FINAL",
            "callback_transport": "WEBHOOK",
            "callback_target": "https://mdm.example.com/cb",
            "commands": [
                {"external_command_id": "C-1", "meter_serial": "M-1", "account_number": "A-1"},
                {"external_command_id": "C-2", "meter_serial": "M-2", "account_number": "A-2"},
            ],
        },
        received_at=now_wall,
    )
    hes_port = _FakeHesCommandPort(mode=HesDispatchMode.SYNC_TERMINAL)
    cis_port = _FakeCisBillingPort(
        {
            "A-1": MeterBillingStatusSnapshot(account_number="A-1", is_paid_in_full=False),
            "A-2": MeterBillingStatusSnapshot(account_number="A-2", is_paid_in_full=False),
        }
    )
    mdm_cb = _FakeMdmCallbackPort()
    activities = RemoteDisconnectActivities(
        policy_repo=policy_repo,
        command_repo=cmd_repo,
        raw_event_repo=raw_repo,
        object_storage=InMemoryObjectStorage(),
        meter_asset_repo=InMemoryMeterAssetRepo([_make_asset("M-1"), _make_asset("M-2")]),
        meter_hes_binding_repo=_InMemoryHesBindingRepo(
            [_make_binding("M-1"), _make_binding("M-2")]
        ),
        service_point_repo=_InMemoryServicePointRepo(),
        consumer_repo=_InMemoryConsumerRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        hes_command_port=hes_port,
        cis_billing_port=cis_port,
        mdm_callback_port=mdm_cb,
    )
    catalog = WorkflowCatalog.from_workflows((RemoteDisconnectBatchWorkflow,))

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        _run_disconnect_workers(env.client, catalog, activities),
    ):
        handle = await env.client.start_workflow(
            RemoteDisconnectBatchWorkflow.run,
            RemoteDisconnectBatchInput(
                raw_event_id="ig_raw_sync_1",
                correlation_id="cor-sync-1",
            ),
            id="disconnect-sync-wf-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )
        outcome = await handle.result()
        history_json = (await handle.fetch_history()).to_json()

    assert outcome.status == DeviceCommandBatchStatus.COMPLETED.value
    assert outcome.succeeded_count == 2
    assert outcome.callback_delivered is True
    assert len(mdm_cb.deliveries) == 1
    assert mdm_cb.deliveries[0][0] == "AGGREGATED_FINAL"
    assert raw_repo.events["ig_raw_sync_1"].status is RawEventStatus.NORMALIZED

    replay_res = await replay_workflow_history_json(
        workflows=(RemoteDisconnectBatchWorkflow,),
        workflow_id="disconnect-sync-wf-1",
        history_json=history_json,
        passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
    )
    assert replay_res.is_ok


@pytest.mark.narrow_integration
async def test_async_hes_signals_stream_callbacks_to_mdm() -> None:
    policy_repo = _InMemoryPolicyRepo(_open_policy())
    cmd_repo = _InMemoryDeviceCommandRepo()
    raw_repo = _InMemoryRawEventRepo()
    now_wall = datetime.now(UTC) - timedelta(minutes=5)
    raw_repo.seed_json(
        "ig_raw_async_1",
        {
            "batch_id": "MDM-ASYNC-1",
            "source_system": "oracle_mdm",
            "response_mode": "STREAMING",
            "callback_transport": "KAFKA",
            "callback_target": "energy.mdm.callbacks",
            "commands": [
                {"external_command_id": "CA-1", "meter_serial": "MA-1", "account_number": "AA-1"},
                {"external_command_id": "CA-2", "meter_serial": "MA-2", "account_number": "AA-2"},
            ],
        },
        received_at=now_wall,
    )
    hes_port = _FakeHesCommandPort(
        mode=HesDispatchMode.ASYNC_ACCEPTED,
        transport=CommandTransport.KAFKA,
    )
    cis_port = _FakeCisBillingPort(
        {
            "AA-1": MeterBillingStatusSnapshot(account_number="AA-1", is_paid_in_full=False),
            "AA-2": MeterBillingStatusSnapshot(account_number="AA-2", is_paid_in_full=False),
        }
    )
    mdm_cb = _FakeMdmCallbackPort()
    activities = RemoteDisconnectActivities(
        policy_repo=policy_repo,
        command_repo=cmd_repo,
        raw_event_repo=raw_repo,
        object_storage=InMemoryObjectStorage(),
        meter_asset_repo=InMemoryMeterAssetRepo([_make_asset("MA-1"), _make_asset("MA-2")]),
        meter_hes_binding_repo=_InMemoryHesBindingRepo(
            [_make_binding("MA-1"), _make_binding("MA-2")]
        ),
        service_point_repo=_InMemoryServicePointRepo(),
        consumer_repo=_InMemoryConsumerRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        hes_command_port=hes_port,
        cis_billing_port=cis_port,
        mdm_callback_port=mdm_cb,
    )
    catalog = WorkflowCatalog.from_workflows((RemoteDisconnectBatchWorkflow,))

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        _run_disconnect_workers(env.client, catalog, activities),
    ):
        handle = await env.client.start_workflow(
            RemoteDisconnectBatchWorkflow.run,
            RemoteDisconnectBatchInput(
                raw_event_id="ig_raw_async_1",
                correlation_id="cor-async-1",
                source_transport="KAFKA",
            ),
            id="disconnect-async-wf-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )
        for _ in range(50):
            progress = await handle.query(RemoteDisconnectBatchWorkflow.get_progress)
            if progress.phase == "AWAITING_CALLBACKS":
                break
            await asyncio.sleep(0.05)
        else:
            pytest.fail("Workflow did not reach AWAITING_CALLBACKS within poll window")

        await handle.signal(
            RemoteDisconnectBatchWorkflow.on_hes_command_result,
            HesCommandResultSignal(
                hes_vendor="landis_gyr",
                hes_command_id="hes-async-MA-1",
                status="SUCCEEDED",
                detail="Opened",
            ),
        )
        await handle.signal(
            RemoteDisconnectBatchWorkflow.on_hes_command_result,
            HesCommandResultSignal(
                hes_vendor="landis_gyr",
                hes_command_id="hes-async-MA-2",
                status="FAILED",
                reason_code="FAILED_RELAY_FAULT",
                detail="Contactor stuck",
            ),
        )
        outcome = await handle.result()

    assert outcome.status == DeviceCommandBatchStatus.PARTIAL.value
    assert outcome.succeeded_count == 1
    assert outcome.failed_count == 1
    event_kinds = [ek for ek, _, _ in mdm_cb.deliveries]
    assert event_kinds.count("COMMAND_RESULT") == 2
    assert event_kinds[-1] == "BATCH_COMPLETED"


@pytest.mark.narrow_integration
async def test_happy_hour_deferral_skips_meter_on_payment_cleared_signal() -> None:
    async with await WorkflowEnvironment.start_time_skipping() as env:
        wf_now = await env.get_current_time()
        # Advance out of late-night midnight boundary so a 35-minute local Happy Hour never wraps.
        if wf_now.hour == 23 or (wf_now.hour == 0 and wf_now.minute < 10):
            await env.sleep(timedelta(hours=2))
            wf_now = await env.get_current_time()
        hh_start = (wf_now - timedelta(minutes=5)).strftime("%H:%M")
        hh_end = (wf_now + timedelta(minutes=30)).strftime("%H:%M")
        policy = _open_policy(
            happy_hours=(
                HappyHourBlackout.create(
                    start_local=hh_start,
                    end_local=hh_end,
                    label="Peak Happy Hour",
                ).unwrap(),
            ),
            require_payment_recheck=False,
        )
        policy_repo = _InMemoryPolicyRepo(policy)
        cmd_repo = _InMemoryDeviceCommandRepo()
        raw_repo = _InMemoryRawEventRepo()
        raw_repo.seed_json(
            "ig_raw_hh_1",
            {
                "batch_id": "MDM-HH-1",
                "source_system": "oracle_mdm",
                "callback_target": "https://mdm.example.com/cb",
                "commands": [
                    {
                        "external_command_id": "H-1",
                        "meter_serial": "MH-1",
                        "account_number": "AH-1",
                    },
                    {
                        "external_command_id": "H-2",
                        "meter_serial": "MH-2",
                        "account_number": "AH-2",
                    },
                ],
            },
            received_at=wf_now - timedelta(minutes=1),
        )
        hes_port = _FakeHesCommandPort(mode=HesDispatchMode.SYNC_TERMINAL)
        activities = RemoteDisconnectActivities(
            policy_repo=policy_repo,
            command_repo=cmd_repo,
            raw_event_repo=raw_repo,
            object_storage=InMemoryObjectStorage(),
            meter_asset_repo=InMemoryMeterAssetRepo([_make_asset("MH-1"), _make_asset("MH-2")]),
            meter_hes_binding_repo=_InMemoryHesBindingRepo(
                [_make_binding("MH-1"), _make_binding("MH-2")]
            ),
            service_point_repo=_InMemoryServicePointRepo(),
            consumer_repo=_InMemoryConsumerRepo(),
            meter_event_repo=InMemoryMeterEventRepo(),
            hes_command_port=hes_port,
            cis_billing_port=_FakeCisBillingPort(),
            mdm_callback_port=_FakeMdmCallbackPort(),
        )
        catalog = WorkflowCatalog.from_workflows((RemoteDisconnectBatchWorkflow,))
        async with _run_disconnect_workers(env.client, catalog, activities):
            handle = await env.client.start_workflow(
                RemoteDisconnectBatchWorkflow.run,
                RemoteDisconnectBatchInput(
                    raw_event_id="ig_raw_hh_1",
                    correlation_id="cor-hh-1",
                ),
                id="disconnect-hh-wf-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            for _ in range(50):
                progress = await handle.query(RemoteDisconnectBatchWorkflow.get_progress)
                if progress.phase == "WAITING_WINDOW" and progress.next_window_open_utc is not None:
                    break
                await asyncio.sleep(0.05)
            else:
                pytest.fail("Workflow did not enter WAITING_WINDOW during Happy Hour blackout")
            await handle.signal(
                RemoteDisconnectBatchWorkflow.on_payment_cleared,
                PaymentClearedSignal(account_number="AH-1", payment_reference="PAY-999"),
            )
            outcome = await handle.result()

    assert outcome.status == DeviceCommandBatchStatus.COMPLETED.value
    assert outcome.skipped_count == 1
    assert outcome.succeeded_count == 1
    assert [c.meter_serial for c in hes_port.dispatched] == ["MH-2"]


@pytest.mark.narrow_integration
async def test_ttl_expiry_invokes_best_effort_hes_cancellation() -> None:
    policy_repo = _InMemoryPolicyRepo(_open_policy(require_payment_recheck=False))
    cmd_repo = _InMemoryDeviceCommandRepo()
    raw_repo = _InMemoryRawEventRepo()
    now_wall = datetime.now(UTC) - timedelta(minutes=1)
    raw_repo.seed_json(
        "ig_raw_ttl_1",
        {
            "batch_id": "MDM-TTL-1",
            "source_system": "oracle_mdm",
            "callback_target": "https://mdm.example.com/cb",
            "commands": [
                {"external_command_id": "T-1", "meter_serial": "MT-1", "account_number": "AT-1"},
            ],
        },
        received_at=now_wall,
    )
    hes_port = _FakeHesCommandPort(mode=HesDispatchMode.ASYNC_ACCEPTED)
    activities = RemoteDisconnectActivities(
        policy_repo=policy_repo,
        command_repo=cmd_repo,
        raw_event_repo=raw_repo,
        object_storage=InMemoryObjectStorage(),
        meter_asset_repo=InMemoryMeterAssetRepo([_make_asset("MT-1")]),
        meter_hes_binding_repo=_InMemoryHesBindingRepo([_make_binding("MT-1")]),
        service_point_repo=_InMemoryServicePointRepo(),
        consumer_repo=_InMemoryConsumerRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        hes_command_port=hes_port,
        cis_billing_port=_FakeCisBillingPort(),
        mdm_callback_port=_FakeMdmCallbackPort(),
    )
    catalog = WorkflowCatalog.from_workflows((RemoteDisconnectBatchWorkflow,))

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        _run_disconnect_workers(env.client, catalog, activities),
    ):
        outcome = await env.client.execute_workflow(
            RemoteDisconnectBatchWorkflow.run,
            RemoteDisconnectBatchInput(
                raw_event_id="ig_raw_ttl_1",
                correlation_id="cor-ttl-1",
            ),
            id="disconnect-ttl-wf-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )

    assert outcome.status == DeviceCommandBatchStatus.EXPIRED.value
    assert outcome.expired_count == 1
    assert len(hes_port.cancelled) == 1


@pytest.mark.narrow_integration
async def test_operator_cancel_signal_terminates_in_flight_batch() -> None:
    policy_repo = _InMemoryPolicyRepo(_open_policy(require_payment_recheck=False))
    cmd_repo = _InMemoryDeviceCommandRepo()
    raw_repo = _InMemoryRawEventRepo()
    raw_repo.seed_json(
        "ig_raw_can_1",
        {
            "batch_id": "MDM-CAN-1",
            "source_system": "oracle_mdm",
            "callback_target": "https://mdm.example.com/cb",
            "commands": [
                {"external_command_id": "X-1", "meter_serial": "MX-1", "account_number": "AX-1"},
            ],
        },
        received_at=datetime.now(UTC) - timedelta(minutes=1),
    )
    hes_port = _FakeHesCommandPort(mode=HesDispatchMode.ASYNC_ACCEPTED)
    activities = RemoteDisconnectActivities(
        policy_repo=policy_repo,
        command_repo=cmd_repo,
        raw_event_repo=raw_repo,
        object_storage=InMemoryObjectStorage(),
        meter_asset_repo=InMemoryMeterAssetRepo([_make_asset("MX-1")]),
        meter_hes_binding_repo=_InMemoryHesBindingRepo([_make_binding("MX-1")]),
        service_point_repo=_InMemoryServicePointRepo(),
        consumer_repo=_InMemoryConsumerRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        hes_command_port=hes_port,
        cis_billing_port=_FakeCisBillingPort(),
        mdm_callback_port=_FakeMdmCallbackPort(),
    )
    catalog = WorkflowCatalog.from_workflows((RemoteDisconnectBatchWorkflow,))

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        _run_disconnect_workers(env.client, catalog, activities),
    ):
        handle = await env.client.start_workflow(
            RemoteDisconnectBatchWorkflow.run,
            RemoteDisconnectBatchInput(
                raw_event_id="ig_raw_can_1",
                correlation_id="cor-can-1",
            ),
            id="disconnect-can-wf-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )
        for _ in range(50):
            progress = await handle.query(RemoteDisconnectBatchWorkflow.get_progress)
            if progress.phase == "AWAITING_CALLBACKS":
                break
            await asyncio.sleep(0.05)
        else:
            pytest.fail("Workflow did not reach AWAITING_CALLBACKS within poll window")
        await handle.signal(
            RemoteDisconnectBatchWorkflow.on_cancel_batch,
            CancelDisconnectBatchSignal(reason="Storm warning issued"),
        )
        outcome = await handle.result()

    assert outcome.status == DeviceCommandBatchStatus.CANCELLED.value
    assert outcome.cancelled_count == 1
    assert len(hes_port.cancelled) == 1


@pytest.mark.narrow_integration
async def test_eligibility_screening_enforces_safety_outage_moratorium_cis_rules() -> None:
    today_utc = datetime.now(UTC).date()
    moratorium = UtilityCalendarEvent.create(
        event_date=today_utc,
        kind=CalendarEventKind.WEATHER_MORATORIUM,
        name="Heatwave Feeder Moratorium",
        scope_feeder_id="FDR-HOT",
    ).unwrap()
    policy_repo = _InMemoryPolicyRepo(
        _open_policy(require_payment_recheck=True),
        events=(moratorium,),
    )
    cmd_repo = _InMemoryDeviceCommandRepo()
    raw_repo = _InMemoryRawEventRepo()
    raw_repo.seed_json(
        "ig_raw_elig_1",
        {
            "batch_id": "MDM-ELIG-1",
            "source_system": "oracle_mdm",
            "callback_target": "https://mdm.example.com/cb",
            "commands": [
                {
                    "external_command_id": "E-LIFE",
                    "meter_serial": "M-LIFE",
                    "account_number": "A-LIFE",
                },
                {
                    "external_command_id": "E-CRIT",
                    "meter_serial": "M-CRIT",
                    "account_number": "A-CRIT",
                },
                {
                    "external_command_id": "E-MOR",
                    "meter_serial": "M-MOR",
                    "account_number": "A-MOR",
                },
                {
                    "external_command_id": "E-OUT",
                    "meter_serial": "M-OUT",
                    "account_number": "A-OUT",
                },
                {
                    "external_command_id": "E-NORELAY",
                    "meter_serial": "M-NORELAY",
                    "account_number": "A-NORELAY",
                },
                {
                    "external_command_id": "E-NOBIND",
                    "meter_serial": "M-NOBIND",
                    "account_number": "A-NOBIND",
                },
                {
                    "external_command_id": "E-DISC",
                    "meter_serial": "M-DISC",
                    "account_number": "A-DISC",
                },
                {
                    "external_command_id": "E-PAID",
                    "meter_serial": "M-PAID",
                    "account_number": "A-PAID",
                },
                {
                    "external_command_id": "E-CISFAIL",
                    "meter_serial": "M-CISFAIL",
                    "account_number": "A-CISFAIL",
                },
            ],
        },
        received_at=datetime.now(UTC) - timedelta(minutes=1),
    )
    meter_event_repo = InMemoryMeterEventRepo()
    await meter_event_repo.bulk_upsert(
        (
            MeterEvent(
                id="ig_mev_1",
                external_event_id="ext-out-1",
                meter_serial="M-OUT",
                hes_vendor="landis_gyr",
                event_category=MeterEventCategory.OUTAGE,
                severity=MeterEventSeverity.SINGLE_METER,
                status=MeterEventStatus.OPEN,
                detected_at_utc=datetime.now(UTC),
            ),
        )
    )
    asset_repo = InMemoryMeterAssetRepo(
        [
            _make_asset("M-LIFE", sp_code="SP-LIFE"),
            _make_asset("M-CRIT", sp_code="SP-CRIT"),
            _make_asset("M-MOR", sp_code="SP-MOR"),
            _make_asset("M-OUT", sp_code="SP-OUT"),
            _make_asset("M-NORELAY", sp_code="SP-NORELAY", has_relay=False),
            _make_asset("M-NOBIND", sp_code="SP-NOBIND"),
            _make_asset("M-DISC", sp_code="SP-DISC", status=MeterLifecycleStatus.DISCONNECTED),
            _make_asset("M-PAID", sp_code="SP-PAID"),
            _make_asset("M-CISFAIL", sp_code="SP-CISFAIL"),
        ],
        topologies=(
            GridTopology.create(
                service_point_code="SP-MOR",
                feeder_id="FDR-HOT",
                transformer_id="TX-HOT",
            ).unwrap(),
        ),
    )
    consumer_repo = _InMemoryConsumerRepo(
        [
            Consumer.create(
                account_number="A-LIFE",
                full_name="Medical Customer",
                is_life_support=True,
            ).unwrap(),
            Consumer.create(
                account_number="A-CRIT",
                full_name="Hospital",
                is_critical_infrastructure=True,
            ).unwrap(),
        ]
    )
    cis_port = _FakeCisBillingPort(
        {
            "A-OUT": MeterBillingStatusSnapshot(account_number="A-OUT", is_paid_in_full=False),
            "A-NORELAY": MeterBillingStatusSnapshot(
                account_number="A-NORELAY", is_paid_in_full=False
            ),
            "A-NOBIND": MeterBillingStatusSnapshot(
                account_number="A-NOBIND", is_paid_in_full=False
            ),
            "A-DISC": MeterBillingStatusSnapshot(account_number="A-DISC", is_paid_in_full=False),
            "A-PAID": MeterBillingStatusSnapshot(account_number="A-PAID", is_paid_in_full=True),
            # A-CISFAIL omitted intentionally to exercise fail-closed FAILED_CIS_UNAVAILABLE
        }
    )
    hes_port = _FakeHesCommandPort(mode=HesDispatchMode.SYNC_TERMINAL)
    activities = RemoteDisconnectActivities(
        policy_repo=policy_repo,
        command_repo=cmd_repo,
        raw_event_repo=raw_repo,
        object_storage=InMemoryObjectStorage(),
        meter_asset_repo=asset_repo,
        meter_hes_binding_repo=_InMemoryHesBindingRepo(
            [
                _make_binding("M-LIFE"),
                _make_binding("M-CRIT"),
                _make_binding("M-MOR"),
                _make_binding("M-OUT"),
                _make_binding("M-NORELAY"),
                _make_binding("M-DISC"),
                _make_binding("M-PAID"),
                _make_binding("M-CISFAIL"),
            ]
        ),
        service_point_repo=_InMemoryServicePointRepo(),
        consumer_repo=consumer_repo,
        meter_event_repo=meter_event_repo,
        hes_command_port=hes_port,
        cis_billing_port=cis_port,
        mdm_callback_port=_FakeMdmCallbackPort(),
    )
    catalog = WorkflowCatalog.from_workflows((RemoteDisconnectBatchWorkflow,))

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        _run_disconnect_workers(env.client, catalog, activities),
    ):
        outcome = await env.client.execute_workflow(
            RemoteDisconnectBatchWorkflow.run,
            RemoteDisconnectBatchInput(
                raw_event_id="ig_raw_elig_1",
                correlation_id="cor-elig-1",
            ),
            id="disconnect-elig-wf-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )

    assert len(hes_port.dispatched) == 0
    assert outcome.blocked_count == 4
    assert outcome.skipped_count == 2
    assert outcome.failed_count == 3
    reasons = {c.meter_serial: c.outcome_reason_code for c in cmd_repo.commands.values()}
    assert reasons["M-LIFE"] is DisconnectReasonCode.BLOCKED_LIFE_SUPPORT
    assert reasons["M-CRIT"] is DisconnectReasonCode.BLOCKED_CRITICAL_CONSUMER
    assert reasons["M-MOR"] is DisconnectReasonCode.BLOCKED_FEEDER_MORATORIUM
    assert reasons["M-OUT"] is DisconnectReasonCode.BLOCKED_ACTIVE_OUTAGE
    assert reasons["M-NORELAY"] is DisconnectReasonCode.REJECTED_NO_DISCONNECT_RELAY
    assert reasons["M-NOBIND"] is DisconnectReasonCode.FAILED_NO_HES_BINDING
    assert reasons["M-DISC"] is DisconnectReasonCode.SKIPPED_ALREADY_DISCONNECTED
    assert reasons["M-PAID"] is DisconnectReasonCode.SKIPPED_PAYMENT_RECEIVED
    assert reasons["M-CISFAIL"] is DisconnectReasonCode.FAILED_CIS_UNAVAILABLE


@pytest.mark.narrow_integration
async def test_continue_as_new_resumes_awaiting_async_signals() -> None:
    policy_repo = _InMemoryPolicyRepo(_open_policy(require_payment_recheck=False))
    cmd_repo = _InMemoryDeviceCommandRepo()
    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-CAN-RESUME",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=4),
        total_count=1,
        now_utc=now,
    ).unwrap()
    await cmd_repo.save_batch(batch)
    cmd = DeviceCommand.create(
        batch_id=batch.id,
        external_command_id="EXT-RES-1",
        meter_serial="M-RES-1",
        expires_at_utc=now + timedelta(hours=4),
    ).unwrap()
    dispatched = cmd.mark_dispatched_async(
        hes_vendor="landis_gyr",
        hes_connection_id=None,
        hes_transport=CommandTransport.REST,
        hes_device_id="DEV-RES-1",
        hes_command_id="hes-res-1",
        hes_delivery_ledger_id=None,
        dispatched_at_utc=now,
    ).unwrap()
    await cmd_repo.save_commands((dispatched,))

    activities = RemoteDisconnectActivities(
        policy_repo=policy_repo,
        command_repo=cmd_repo,
        raw_event_repo=_InMemoryRawEventRepo(),
        object_storage=InMemoryObjectStorage(),
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_hes_binding_repo=_InMemoryHesBindingRepo(),
        service_point_repo=_InMemoryServicePointRepo(),
        consumer_repo=_InMemoryConsumerRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        hes_command_port=_FakeHesCommandPort(),
        cis_billing_port=_FakeCisBillingPort(),
        mdm_callback_port=_FakeMdmCallbackPort(),
    )
    catalog = WorkflowCatalog.from_workflows((RemoteDisconnectBatchWorkflow,))

    async with (
        await WorkflowEnvironment.start_time_skipping() as env,
        _run_disconnect_workers(env.client, catalog, activities),
    ):
        outcome = await env.client.execute_workflow(
            RemoteDisconnectBatchWorkflow.run,
            RemoteDisconnectBatchInput(
                raw_event_id="",
                correlation_id="cor-resume-1",
                batch_id=batch.id,
                pending_async_count=1,
                expires_at_utc=batch.expires_at_utc,
                dispatched_phase_complete=True,
                hes_signals_backlog=(
                    HesCommandResultSignal(
                        command_id=dispatched.id,
                        status="SUCCEEDED",
                        detail="Confirmed after continue-as-new",
                    ),
                ),
            ),
            id="disconnect-resume-wf-1",
            task_queue=WorkflowTaskQueue.DEFAULT.value,
        )

    assert outcome.status == DeviceCommandBatchStatus.COMPLETED.value
    assert outcome.succeeded_count == 1


@pytest.mark.narrow_integration
async def test_expired_before_window_marks_batch_expired() -> None:
    async with await WorkflowEnvironment.start_time_skipping() as env:
        wf_now = await env.get_current_time()
        holiday_today = UtilityCalendarEvent.create(
            event_date=wf_now.date(),
            kind=CalendarEventKind.PUBLIC_HOLIDAY,
            name="National Holiday",
        ).unwrap()
        holiday_tomorrow = UtilityCalendarEvent.create(
            event_date=wf_now.date() + timedelta(days=1),
            kind=CalendarEventKind.PUBLIC_HOLIDAY,
            name="National Holiday Day 2",
        ).unwrap()
        policy_repo = _InMemoryPolicyRepo(
            _open_policy(require_payment_recheck=False),
            events=(holiday_today, holiday_tomorrow),
        )
        cmd_repo = _InMemoryDeviceCommandRepo()
        raw_repo = _InMemoryRawEventRepo()
        raw_repo.seed_json(
            "ig_raw_hol_1",
            {
                "batch_id": "MDM-HOL-1",
                "source_system": "oracle_mdm",
                "callback_target": "https://mdm.example.com/cb",
                "expires_at_utc": (wf_now + timedelta(hours=2)).isoformat(),
                "commands": [
                    {
                        "external_command_id": "HL-1",
                        "meter_serial": "M-HL-1",
                        "account_number": "A-HL-1",
                    },
                ],
            },
            received_at=wf_now - timedelta(minutes=1),
        )
        activities = RemoteDisconnectActivities(
            policy_repo=policy_repo,
            command_repo=cmd_repo,
            raw_event_repo=raw_repo,
            object_storage=InMemoryObjectStorage(),
            meter_asset_repo=InMemoryMeterAssetRepo([_make_asset("M-HL-1")]),
            meter_hes_binding_repo=_InMemoryHesBindingRepo([_make_binding("M-HL-1")]),
            service_point_repo=_InMemoryServicePointRepo(),
            consumer_repo=_InMemoryConsumerRepo(),
            meter_event_repo=InMemoryMeterEventRepo(),
            hes_command_port=_FakeHesCommandPort(),
            cis_billing_port=_FakeCisBillingPort(),
            mdm_callback_port=_FakeMdmCallbackPort(),
        )
        catalog = WorkflowCatalog.from_workflows((RemoteDisconnectBatchWorkflow,))
        async with _run_disconnect_workers(env.client, catalog, activities):
            outcome = await env.client.execute_workflow(
                RemoteDisconnectBatchWorkflow.run,
                RemoteDisconnectBatchInput(
                    raw_event_id="ig_raw_hol_1",
                    correlation_id="cor-hol-1",
                ),
                id="disconnect-hol-wf-1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )

    assert outcome.status == DeviceCommandBatchStatus.EXPIRED.value
    assert outcome.expired_count == 1
    cmd = next(iter(cmd_repo.commands.values()))
    assert cmd.outcome_reason_code is DisconnectReasonCode.EXPIRED_BEFORE_WINDOW


@pytest.mark.unit
async def test_late_hes_callback_recorded_without_mutating_terminal_command() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = _InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-LATE-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=1),
        total_count=1,
        now_utc=now,
    ).unwrap()
    await cmd_repo.save_batch(batch)
    expired_cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-LATE-1",
            meter_serial="M-LATE-1",
            expires_at_utc=now + timedelta(hours=1),
        )
        .unwrap()
        .mark_terminal(
            status=DeviceCommandStatus.EXPIRED,
            reason_code=DisconnectReasonCode.EXPIRED_AWAITING_HES,
            detail="Expired",
            completed_at_utc=now + timedelta(hours=1),
        )
        .unwrap()
    )
    await cmd_repo.save_commands((expired_cmd,))
    activities = RemoteDisconnectActivities(
        policy_repo=_InMemoryPolicyRepo(_open_policy()),
        command_repo=cmd_repo,
        raw_event_repo=_InMemoryRawEventRepo(),
        object_storage=InMemoryObjectStorage(),
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_hes_binding_repo=_InMemoryHesBindingRepo(),
        service_point_repo=_InMemoryServicePointRepo(),
        consumer_repo=_InMemoryConsumerRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        hes_command_port=_FakeHesCommandPort(),
        cis_billing_port=_FakeCisBillingPort(),
        mdm_callback_port=_FakeMdmCallbackPort(),
    )
    res = await activities.process_disconnect_signals_batch(
        ProcessSignalsBatchRequestDto(
            batch_id=batch.id,
            correlation_id="cor-late-1",
            hes_signals=(
                HesCommandResultSignal(
                    command_id=expired_cmd.id,
                    status="SUCCEEDED",
                    detail="Late HES confirmation",
                ),
            ),
            now_utc=now + timedelta(hours=2),
        )
    )
    assert res.processed_hes_signals == 1
    persisted = await cmd_repo.get_command_by_id(expired_cmd.id)
    assert persisted is not None
    assert persisted.status is DeviceCommandStatus.EXPIRED
    assert persisted.late_callback_json is not None
    assert persisted.late_callback_json["status"] == "SUCCEEDED"


@pytest.mark.unit
async def test_initialize_rejects_duplicate_external_batch_owned_by_other_workflow() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = _InMemoryDeviceCommandRepo()
    raw_repo = _InMemoryRawEventRepo()
    raw_repo.seed_json(
        "ig_raw_dup_1",
        {
            "batch_id": "MDM-DUP-1",
            "source_system": "oracle_mdm",
            "commands": [{"meter_serial": "M-DUP-1"}],
        },
        received_at=now,
    )
    existing = DeviceCommandBatch.create(
        external_batch_id="MDM-DUP-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="wf-owner-1",
        now_utc=now,
    ).unwrap()
    await cmd_repo.save_batch(existing)
    activities = RemoteDisconnectActivities(
        policy_repo=_InMemoryPolicyRepo(_open_policy()),
        command_repo=cmd_repo,
        raw_event_repo=raw_repo,
        object_storage=InMemoryObjectStorage(),
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_hes_binding_repo=_InMemoryHesBindingRepo(),
        service_point_repo=_InMemoryServicePointRepo(),
        consumer_repo=_InMemoryConsumerRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        hes_command_port=_FakeHesCommandPort(),
        cis_billing_port=_FakeCisBillingPort(),
        mdm_callback_port=_FakeMdmCallbackPort(),
    )
    with pytest.raises(ApplicationError) as exc_info:
        await activities.initialize_disconnect_batch(
            InitializeBatchRequestDto(
                raw_event_id="ig_raw_dup_1",
                correlation_id="cor-dup-2",
                workflow_id="wf-intruder-2",
                now_utc=now,
            )
        )
    assert exc_info.value.type == "DUPLICATE_EXTERNAL_BATCH_ACTIVE"
    assert exc_info.value.non_retryable is True


@pytest.mark.unit
async def test_dispatch_chunk_retries_on_delivery_already_in_flight() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = _InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-INFLIGHT-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        now_utc=now,
    ).unwrap()
    await cmd_repo.save_batch(batch)
    cmd = DeviceCommand.create(
        batch_id=batch.id,
        external_command_id="EXT-IF-1",
        meter_serial="M-IF-1",
        expires_at_utc=now + timedelta(hours=2),
    ).unwrap()
    await cmd_repo.save_commands((cmd,))

    class _InFlightHesPort(_FakeHesCommandPort):
        def __init__(self, code: str) -> None:
            super().__init__()
            self._code = code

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
            _ = (
                batch_id,
                command,
                hes_vendor,
                hes_device_id,
                hes_connection_id,
                command_type,
                correlation_id,
                expires_at_utc,
            )
            return Result.fail(
                ConflictError(
                    code=self._code,
                    message="Delivery lease active.",
                    remediation_hint="Retry after lease expires.",
                )
            )

    activities = RemoteDisconnectActivities(
        policy_repo=_InMemoryPolicyRepo(_open_policy()),
        command_repo=cmd_repo,
        raw_event_repo=_InMemoryRawEventRepo(),
        object_storage=InMemoryObjectStorage(),
        meter_asset_repo=InMemoryMeterAssetRepo([_make_asset("M-IF-1")]),
        meter_hes_binding_repo=_InMemoryHesBindingRepo([_make_binding("M-IF-1")]),
        service_point_repo=_InMemoryServicePointRepo(),
        consumer_repo=_InMemoryConsumerRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        hes_command_port=_InFlightHesPort("DELIVERY_ALREADY_IN_FLIGHT"),
        cis_billing_port=_FakeCisBillingPort(),
        mdm_callback_port=_FakeMdmCallbackPort(),
    )
    with pytest.raises(ApplicationError) as exc_info:
        await activities.dispatch_hes_command_chunk(
            DispatchHesChunkRequestDto(
                batch_id=batch.id,
                hes_vendor="landis_gyr",
                hes_connection_id=None,
                correlation_id="cor-if-1",
                now_utc=now,
                command_ids=(cmd.id,),
            )
        )
    assert exc_info.value.type == "DELIVERY_ALREADY_IN_FLIGHT"
    assert exc_info.value.non_retryable is False
    persisted = await cmd_repo.get_command_by_id(cmd.id)
    assert persisted is not None
    assert persisted.status is DeviceCommandStatus.PENDING


@pytest.mark.unit
async def test_streaming_retry_completes_mdm_callback_without_late_corruption() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = _InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-STRM-RETRY-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.STREAMING,
        callback_transport=CommandTransport.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        now_utc=now,
    ).unwrap()
    await cmd_repo.save_batch(batch)
    c1 = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-SR-1",
            meter_serial="M-SR-1",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_terminal(
            status=DeviceCommandStatus.SUCCEEDED,
            reason_code=DisconnectReasonCode.HES_DISCONNECTED,
            detail="Disconnected before transient MDM 503",
            completed_at_utc=now,
        )
        .unwrap()
    )
    await cmd_repo.save_commands((c1,))
    mdm_cb = _FakeMdmCallbackPort()
    activities = RemoteDisconnectActivities(
        policy_repo=_InMemoryPolicyRepo(_open_policy()),
        command_repo=cmd_repo,
        raw_event_repo=_InMemoryRawEventRepo(),
        object_storage=InMemoryObjectStorage(),
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_hes_binding_repo=_InMemoryHesBindingRepo(),
        service_point_repo=_InMemoryServicePointRepo(),
        consumer_repo=_InMemoryConsumerRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        hes_command_port=_FakeHesCommandPort(),
        cis_billing_port=_FakeCisBillingPort(),
        mdm_callback_port=mdm_cb,
    )
    sig_res = await activities.process_disconnect_signals_batch(
        ProcessSignalsBatchRequestDto(
            batch_id=batch.id,
            correlation_id="cor-sr-1",
            hes_signals=(HesCommandResultSignal(command_id=c1.id, status="SUCCEEDED"),),
            now_utc=now + timedelta(seconds=5),
        )
    )
    assert sig_res.processed_hes_signals == 1
    refreshed_c1 = await cmd_repo.get_command_by_id(c1.id)
    assert refreshed_c1 is not None
    assert refreshed_c1.mdm_callback_delivery_id is not None
    assert refreshed_c1.late_callback_json is None
    assert [ek for ek, _, _ in mdm_cb.deliveries] == ["COMMAND_RESULT"]


@pytest.mark.unit
async def test_finalize_streaming_sweeps_missing_command_callbacks() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = _InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-STRM-SWEEP",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.STREAMING,
        callback_transport=CommandTransport.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        now_utc=now,
    ).unwrap()
    await cmd_repo.save_batch(batch)
    c2 = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-SR-2",
            meter_serial="M-SR-2",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_terminal(
            status=DeviceCommandStatus.SKIPPED,
            reason_code=DisconnectReasonCode.SKIPPED_PAYMENT_RECEIVED,
            detail="Paid before transient MDM 503",
            completed_at_utc=now,
        )
        .unwrap()
    )
    await cmd_repo.save_commands((c2,))
    mdm_cb = _FakeMdmCallbackPort()
    activities = RemoteDisconnectActivities(
        policy_repo=_InMemoryPolicyRepo(_open_policy()),
        command_repo=cmd_repo,
        raw_event_repo=_InMemoryRawEventRepo(),
        object_storage=InMemoryObjectStorage(),
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_hes_binding_repo=_InMemoryHesBindingRepo(),
        service_point_repo=_InMemoryServicePointRepo(),
        consumer_repo=_InMemoryConsumerRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        hes_command_port=_FakeHesCommandPort(),
        cis_billing_port=_FakeCisBillingPort(),
        mdm_callback_port=mdm_cb,
    )
    fin_res = await activities.finalize_disconnect_batch(
        FinalizeDisconnectBatchRequestDto(
            batch_id=batch.id,
            policy_key=batch.policy_key,
            correlation_id="cor-sr-2",
            now_utc=now + timedelta(seconds=10),
            finalization_reason=FinalizationReason.COMPLETED,
        )
    )
    assert fin_res.callback_delivered is True
    assert [ek for ek, _, _ in mdm_cb.deliveries] == ["COMMAND_RESULT", "BATCH_COMPLETED"]
    refreshed_c2 = await cmd_repo.get_command_by_id(c2.id)
    assert refreshed_c2 is not None
    assert refreshed_c2.mdm_callback_delivery_id is not None


@pytest.mark.unit
async def test_dispatch_chunk_raises_non_retryable_on_stale_in_flight_delivery() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = _InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-STALE-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        now_utc=now,
    ).unwrap()
    await cmd_repo.save_batch(batch)
    cmd = DeviceCommand.create(
        batch_id=batch.id,
        external_command_id="EXT-ST-1",
        meter_serial="M-ST-1",
        expires_at_utc=now + timedelta(hours=2),
    ).unwrap()
    await cmd_repo.save_commands((cmd,))

    class _StaleHesPort(_FakeHesCommandPort):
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
            _ = (
                batch_id,
                command,
                hes_vendor,
                hes_device_id,
                hes_connection_id,
                command_type,
                correlation_id,
                expires_at_utc,
            )
            return Result.fail(
                ConflictError(
                    code="DELIVERY_STALE_IN_FLIGHT_REQUIRES_RECONCILIATION",
                    message="Stale in-flight lease requires manual reconciliation.",
                    remediation_hint="Reconcile delivery ledger before retrying.",
                )
            )

    activities = RemoteDisconnectActivities(
        policy_repo=_InMemoryPolicyRepo(_open_policy()),
        command_repo=cmd_repo,
        raw_event_repo=_InMemoryRawEventRepo(),
        object_storage=InMemoryObjectStorage(),
        meter_asset_repo=InMemoryMeterAssetRepo([_make_asset("M-ST-1")]),
        meter_hes_binding_repo=_InMemoryHesBindingRepo([_make_binding("M-ST-1")]),
        service_point_repo=_InMemoryServicePointRepo(),
        consumer_repo=_InMemoryConsumerRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        hes_command_port=_StaleHesPort(),
        cis_billing_port=_FakeCisBillingPort(),
        mdm_callback_port=_FakeMdmCallbackPort(),
    )
    with pytest.raises(ApplicationError) as exc_info:
        await activities.dispatch_hes_command_chunk(
            DispatchHesChunkRequestDto(
                batch_id=batch.id,
                hes_vendor="landis_gyr",
                hes_connection_id=None,
                correlation_id="cor-st-1",
                now_utc=now,
                command_ids=(cmd.id,),
            )
        )
    assert exc_info.value.type == "DELIVERY_STALE_IN_FLIGHT_REQUIRES_RECONCILIATION"
    assert exc_info.value.non_retryable is True
    persisted = await cmd_repo.get_command_by_id(cmd.id)
    assert persisted is not None
    assert persisted.status is DeviceCommandStatus.PENDING


@pytest.mark.unit
async def test_process_signals_resolves_payment_by_meter_serial_via_batch_index() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = _InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-PAY-SERIAL",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=2,
        now_utc=now,
    ).unwrap()
    await cmd_repo.save_batch(batch)
    c1 = DeviceCommand.create(
        batch_id=batch.id,
        external_command_id="EXT-PS-1",
        meter_serial="M-PS-1",
        expires_at_utc=now + timedelta(hours=2),
    ).unwrap()
    c2 = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-PS-2",
            meter_serial="M-PS-2",
            expires_at_utc=now + timedelta(hours=2),
        )
        .unwrap()
        .mark_dispatched_async(
            hes_vendor="landis_gyr",
            hes_connection_id=None,
            hes_transport=CommandTransport.REST,
            hes_device_id="DEV-PS-2",
            hes_command_id="hes-ps-2",
            hes_delivery_ledger_id=None,
            dispatched_at_utc=now,
        )
        .unwrap()
    )
    await cmd_repo.save_commands((c1, c2))
    activities = RemoteDisconnectActivities(
        policy_repo=_InMemoryPolicyRepo(_open_policy()),
        command_repo=cmd_repo,
        raw_event_repo=_InMemoryRawEventRepo(),
        object_storage=InMemoryObjectStorage(),
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_hes_binding_repo=_InMemoryHesBindingRepo(),
        service_point_repo=_InMemoryServicePointRepo(),
        consumer_repo=_InMemoryConsumerRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        hes_command_port=_FakeHesCommandPort(),
        cis_billing_port=_FakeCisBillingPort(),
        mdm_callback_port=_FakeMdmCallbackPort(),
    )
    res = await activities.process_disconnect_signals_batch(
        ProcessSignalsBatchRequestDto(
            batch_id=batch.id,
            correlation_id="cor-ps-1",
            payment_signals=(
                PaymentClearedSignal(meter_serial="M-PS-1", payment_reference="PAY-SER-1"),
            ),
            hes_signals=(HesCommandResultSignal(hes_command_id="hes-ps-2", status="SUCCEEDED"),),
            now_utc=now + timedelta(seconds=10),
        )
    )
    assert res.processed_payment_signals == 1
    assert res.processed_hes_signals == 1
    assert res.remaining_async_count == 0
    saved_c1 = await cmd_repo.get_command_by_id(c1.id)
    saved_c2 = await cmd_repo.get_command_by_id(c2.id)
    assert saved_c1 is not None and saved_c1.status is DeviceCommandStatus.SKIPPED
    assert saved_c2 is not None and saved_c2.status is DeviceCommandStatus.SUCCEEDED


@pytest.mark.unit
async def test_finalize_flushes_over_200_commands_in_chunks() -> None:
    now = datetime(2026, 6, 15, 10, 0, tzinfo=UTC)
    cmd_repo = _InMemoryDeviceCommandRepo()
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-BIG-FIN",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        callback_target="https://mdm.example.com/cb",
        expires_at_utc=now + timedelta(hours=1),
        total_count=205,
        now_utc=now,
    ).unwrap()
    await cmd_repo.save_batch(batch)
    cmds = tuple(
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id=f"EXT-BF-{i}",
            meter_serial=f"M-BF-{i}",
            expires_at_utc=now + timedelta(hours=1),
        ).unwrap()
        for i in range(205)
    )
    await cmd_repo.save_commands(cmds)
    activities = RemoteDisconnectActivities(
        policy_repo=_InMemoryPolicyRepo(_open_policy()),
        command_repo=cmd_repo,
        raw_event_repo=_InMemoryRawEventRepo(),
        object_storage=InMemoryObjectStorage(),
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_hes_binding_repo=_InMemoryHesBindingRepo(),
        service_point_repo=_InMemoryServicePointRepo(),
        consumer_repo=_InMemoryConsumerRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        hes_command_port=_FakeHesCommandPort(),
        cis_billing_port=_FakeCisBillingPort(),
        mdm_callback_port=_FakeMdmCallbackPort(),
    )
    fin = await activities.finalize_disconnect_batch(
        FinalizeDisconnectBatchRequestDto(
            batch_id=batch.id,
            policy_key=batch.policy_key,
            correlation_id="cor-bf-1",
            now_utc=now + timedelta(hours=2),
            finalization_reason=FinalizationReason.CANCELLED,
            cancel_reason="Operator storm cancellation",
        )
    )
    assert fin.cancelled_count == 205
    assert fin.status == DeviceCommandBatchStatus.CANCELLED.value
