"""Typed in-memory repository fakes for RemoteDisconnectBatchWorkflow tests."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from datetime import date, datetime

from audit import RawEventAudit
from energy.entities.models import (
    Consumer,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandStatus,
    DisconnectPolicy,
    MeterHesBinding,
    ServicePoint,
    UtilityCalendarEvent,
)
from seedwork import DomainError, JsonDict, Result


class InMemoryPolicyRepo:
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


class InMemoryDeviceCommandRepo:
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


class InMemoryRawEventRepo:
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


class InMemoryHesBindingRepo:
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


class InMemoryServicePointRepo:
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


class InMemoryConsumerRepo:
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
