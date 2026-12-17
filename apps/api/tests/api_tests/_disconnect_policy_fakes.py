"""In-memory fakes and FastAPI TestClient builder for disconnect policy & command API tests."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date

from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime, IngressTemporalDispatcherPort
from energy_canonical import (
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandStatus,
    DisconnectPolicy,
    UtilityCalendarEvent,
)
from energy_store import build_energy_policy_type_registry
from policies import Policy
from seedwork import DomainError, JsonDict, Result

from ._fakes import InMemoryOpsStore, OidcTestHarness


class InMemoryGenericPolicyRepo:
    def __init__(self) -> None:
        self.policies: dict[str, Policy] = {}

    async def get_by_id(self, policy_id: str) -> Policy | None:
        return self.policies.get(policy_id.strip())

    async def get_by_key(self, policy_key: str) -> Policy | None:
        clean = policy_key.strip().lower()
        return next((p for p in self.policies.values() if p.policy_key == clean), None)

    async def list_policies(
        self, *, policy_type: str | None = None, active_only: bool = False
    ) -> tuple[Policy, ...]:
        items = list(self.policies.values())
        if policy_type:
            clean = policy_type.strip().lower()
            items = [p for p in items if p.policy_type == clean]
        if active_only:
            items = [p for p in items if p.is_active]
        return tuple(sorted(items, key=lambda p: (p.policy_type, p.name)))

    async def save(self, policy: Policy) -> Result[Policy, DomainError]:
        self.policies[policy.id] = policy
        return Result.ok(policy)

    async def delete(self, policy_id: str) -> Result[bool, DomainError]:
        return Result.ok(self.policies.pop(policy_id.strip(), None) is not None)


class InMemoryPolicyRepo:
    def __init__(self) -> None:
        self.policies: dict[str, DisconnectPolicy] = {}
        self.events: dict[str, UtilityCalendarEvent] = {}

    async def get_policy(
        self, policy_key: str = "credit_disconnect_default"
    ) -> DisconnectPolicy | None:
        return self.policies.get(policy_key.strip().lower())

    async def save_policy(self, policy: DisconnectPolicy) -> Result[DisconnectPolicy, DomainError]:
        self.policies[policy.policy_key] = policy
        return Result.ok(policy)

    async def list_calendar_events(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        active_only: bool = True,
    ) -> tuple[UtilityCalendarEvent, ...]:
        items = list(self.events.values())
        if active_only:
            items = [e for e in items if e.is_active]
        if start_date is not None:
            items = [e for e in items if e.event_date >= start_date]
        if end_date is not None:
            items = [e for e in items if e.event_date <= end_date]
        return tuple(sorted(items, key=lambda e: (e.event_date, e.id)))

    async def save_calendar_event(
        self, event: UtilityCalendarEvent
    ) -> Result[UtilityCalendarEvent, DomainError]:
        self.events[event.id] = event
        return Result.ok(event)

    async def delete_calendar_event(self, event_id: str) -> Result[bool, DomainError]:
        return Result.ok(self.events.pop(event_id, None) is not None)


class InMemoryCommandRepo:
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
        _ = (source_system, external_batch_id)
        return None

    async def get_batch_by_workflow_id(
        self, temporal_workflow_id: str
    ) -> DeviceCommandBatch | None:
        _ = temporal_workflow_id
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
        for c in commands:
            self.commands[c.id] = c
        return Result.ok((batch, tuple(commands)))

    async def save_commands(
        self, commands: Sequence[DeviceCommand]
    ) -> Result[tuple[DeviceCommand, ...], DomainError]:
        for c in commands:
            self.commands[c.id] = c
        return Result.ok(tuple(commands))

    async def get_command_by_id(self, command_id: str) -> DeviceCommand | None:
        return self.commands.get(command_id)

    async def get_commands_by_ids(self, command_ids: Sequence[str]) -> tuple[DeviceCommand, ...]:
        return tuple(self.commands[cid] for cid in command_ids if cid in self.commands)

    async def get_command_by_hes_command_id(
        self, *, hes_vendor: str, hes_command_id: str
    ) -> DeviceCommand | None:
        _ = (hes_vendor, hes_command_id)
        return None

    async def list_commands_by_batch(
        self, batch_id: str, *, limit: int = 5000, offset: int = 0
    ) -> tuple[DeviceCommand, ...]:
        rows = [c for c in self.commands.values() if c.batch_id == batch_id]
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
        rows = [c for c in self.commands.values() if c.batch_id == batch_id and c.status in allowed]
        return tuple(rows[offset : offset + limit])

    async def list_pending_commands_for_hes(
        self,
        batch_id: str,
        *,
        hes_vendor: str,
        hes_connection_id: str | None = None,
        limit: int = 50,
    ) -> tuple[DeviceCommand, ...]:
        rows = [
            c
            for c in self.commands.values()
            if c.batch_id == batch_id
            and c.hes_vendor == hes_vendor
            and c.hes_connection_id == hes_connection_id
            and c.status in (DeviceCommandStatus.PENDING, DeviceCommandStatus.WAITING_WINDOW)
        ]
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


class StubDispatcher(IngressTemporalDispatcherPort):
    def __init__(self, *, signal_delivered: bool = True) -> None:
        self.signals: list[tuple[str, str, JsonDict]] = []
        self.signal_delivered = signal_delivered

    async def start_command_workflow(
        self,
        *,
        workflow_type: str,
        workflow_id: str,
        payload: JsonDict,
        task_queue: str | None = None,
    ) -> Result[str, DomainError]:
        _ = (workflow_type, payload, task_queue)
        return Result.ok(workflow_id)

    async def signal_command_workflow(
        self,
        *,
        workflow_id: str,
        signal_name: str,
        payload: JsonDict,
    ) -> Result[bool, DomainError]:
        self.signals.append((workflow_id, signal_name, payload))
        return Result.ok(self.signal_delivered)


def build_disconnect_policy_client() -> tuple[
    TestClient,
    OidcTestHarness,
    InMemoryOpsStore,
    InMemoryPolicyRepo,
    InMemoryCommandRepo,
    StubDispatcher,
]:
    harness = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    generic_policy_repo = InMemoryGenericPolicyRepo()
    policy_repo = InMemoryPolicyRepo()
    cmd_repo = InMemoryCommandRepo()
    dispatcher = StubDispatcher()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            ops_store=ops_store,
            policy_repo=generic_policy_repo,
            policy_registry=build_energy_policy_type_registry(),
            disconnect_policy_repo=policy_repo,
            device_command_repo=cmd_repo,
            ingress_dispatcher=dispatcher,
        )
    )
    return TestClient(app), harness, ops_store, policy_repo, cmd_repo, dispatcher
