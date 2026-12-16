"""API tests for DB-configurable Disconnect Policies, Calendar Events, Batch Cancel & Device Commands Explorer."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from api.adapters.sqlalchemy_ops_store import _delivery_contains_device_command
from api.main import create_app
from api.ports import ApiRuntime, IngressTemporalDispatcherPort
from audit import PlatformAuditAction, RawEventAudit
from delivery_ledger import DeliveryLedgerEntry, DeliveryTransport
from energy_canonical import (
    CommandResponseMode,
    CommandTransport,
    DeliverySourceRefType,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandBatchStatus,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectPolicy,
    DisconnectReasonCode,
    EnergyAuditAction,
    HesDispatchMode,
    UtilityCalendarEvent,
)
from energy_store import ENERGY_REMOTE_DISCONNECT_POLICY_TYPE, build_energy_policy_type_registry
from policies import Policy
from seedwork import DomainError, JsonDict, Result

from ._fakes import InMemoryOpsStore, OidcTestHarness


class _InMemoryGenericPolicyRepo:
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


class _InMemoryPolicyRepo:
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


class _InMemoryCommandRepo:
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


class _StubDispatcher(IngressTemporalDispatcherPort):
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


def _build_client() -> tuple[
    TestClient,
    OidcTestHarness,
    InMemoryOpsStore,
    _InMemoryPolicyRepo,
    _InMemoryCommandRepo,
    _StubDispatcher,
]:
    harness = OidcTestHarness()
    ops_store = InMemoryOpsStore()
    generic_policy_repo = _InMemoryGenericPolicyRepo()
    policy_repo = _InMemoryPolicyRepo()
    cmd_repo = _InMemoryCommandRepo()
    dispatcher = _StubDispatcher()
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


@pytest.mark.unit
def test_policy_types_endpoint_lists_energy_remote_disconnect_schema() -> None:
    client, harness, _, _, _, _ = _build_client()
    token = harness.mint_token("usr_viewer")
    resp = client.get(
        "/api/v1/policies/types",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 200
    items = resp.json()["items"]
    assert len(items) == 1
    assert items[0]["policy_type"] == ENERGY_REMOTE_DISCONNECT_POLICY_TYPE
    assert items[0]["display_name"] == "Remote Disconnection Policy"
    assert any(f["key"] == "happy_hour_blackouts" for f in items[0]["fields"])


@pytest.mark.unit
def test_generic_policies_crud_lifecycle_supports_multiple_named_policies() -> None:
    client, harness, ops_store, _, _, _ = _build_client()
    viewer_tok = harness.mint_token("usr_viewer")
    op_tok = harness.mint_token("usr_operator")

    create_payload = {
        "policy_key": "residential_credit_disconnect",
        "name": "Residential Credit Disconnect",
        "policy_type": ENERGY_REMOTE_DISCONNECT_POLICY_TYPE,
        "description": "Strict residential disconnect window with midday happy hour.",
        "scope_json": {"tariff_class": "RESIDENTIAL"},
        "config_json": {
            "iana_timezone": "America/Chicago",
            "allowed_weekdays": [0, 1, 2, 3, 4],
            "allowed_window_start_local": "08:30",
            "allowed_window_end_local": "15:30",
            "friday_cutoff_local": "12:00",
            "happy_hour_blackouts": [
                {"start_local": "12:00", "end_local": "13:00", "label": "Lunch Peak"}
            ],
            "default_command_ttl_minutes": 180,
            "max_commands_per_hes_per_min": 250,
        },
        "reason": "Initial residential policy setup",
    }
    forbidden = client.post(
        "/api/v1/policies",
        json=create_payload,
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert forbidden.status_code == 403

    created = client.post(
        "/api/v1/policies",
        json=create_payload,
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert created.status_code == 201
    body = created.json()
    policy_id = body["id"]
    assert body["name"] == "Residential Credit Disconnect"
    assert body["version"] == 1
    assert body["config_json"]["happy_hour_blackouts"][0]["label"] == "Lunch Peak"

    updated = client.put(
        f"/api/v1/policies/{policy_id}",
        json={
            "name": "Residential Credit Disconnect v2",
            "config_json": {
                **body["config_json"],
                "default_command_ttl_minutes": 360,
            },
            "reason": "Extended TTL window",
        },
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert updated.status_code == 200
    assert updated.json()["version"] == 2
    assert updated.json()["config_json"]["default_command_ttl_minutes"] == 360

    listed = client.get(
        "/api/v1/policies",
        params={"policy_type": ENERGY_REMOTE_DISCONNECT_POLICY_TYPE},
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert listed.status_code == 200
    assert len(listed.json()["items"]) == 1

    admin_tok = harness.mint_token("usr_replay_admin")
    forbidden_del = client.delete(
        f"/api/v1/policies/{policy_id}",
        params={"reason": "Retired policy"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert forbidden_del.status_code == 403

    noop_put = client.put(
        f"/api/v1/policies/{policy_id}",
        json={"name": updated.json()["name"], "reason": "No-op update check"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert noop_put.status_code == 200
    assert noop_put.json()["version"] == 2

    deleted = client.delete(
        f"/api/v1/policies/{policy_id}",
        params={"reason": "Retired policy"},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert deleted.status_code == 200
    assert deleted.json()["deleted"] is True

    actions = {e.action for e in ops_store.audit_entries}
    assert PlatformAuditAction.POLICY_CREATE.value in actions
    assert PlatformAuditAction.POLICY_UPDATE.value in actions
    assert PlatformAuditAction.POLICY_DELETE.value in actions


@pytest.mark.unit
def test_calendar_event_crud_lifecycle() -> None:
    client, harness, ops_store, _, _, _ = _build_client()
    op_tok = harness.mint_token("usr_operator")

    created = client.post(
        "/api/v1/energy/calendar",
        json={
            "event_date": "2026-07-04",
            "kind": "WEATHER_MORATORIUM",
            "name": "Heatwave Moratorium",
            "scope_feeder_id": "FDR-WEST-01",
            "reason": "NWS Heat Advisory",
        },
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert created.status_code == 201
    event_id = created.json()["id"]

    listed = client.get(
        "/api/v1/energy/calendar",
        params={"start_date": "2026-07-01", "end_date": "2026-07-31"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert listed.status_code == 200
    assert len(listed.json()["items"]) == 1
    assert listed.json()["items"][0]["scope_feeder_id"] == "FDR-WEST-01"

    admin_tok = harness.mint_token("usr_replay_admin")
    forbidden_cal_del = client.delete(
        f"/api/v1/energy/calendar/{event_id}",
        params={"reason": "Heat advisory lifted"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert forbidden_cal_del.status_code == 403

    deleted = client.delete(
        f"/api/v1/energy/calendar/{event_id}",
        params={"reason": "Heat advisory lifted"},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert deleted.status_code == 200
    assert deleted.json()["deleted"] is True

    missing = client.delete(
        f"/api/v1/energy/calendar/{event_id}",
        params={"reason": "Duplicate delete"},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert missing.status_code == 404
    actions = {e.action for e in ops_store.audit_entries}
    assert EnergyAuditAction.CALENDAR_EVENT_CREATE.value in actions
    assert EnergyAuditAction.CALENDAR_EVENT_DELETE.value in actions


@pytest.mark.unit
def test_cancel_command_batch_signals_temporal_workflow() -> None:
    client, harness, ops_store, _, cmd_repo, dispatcher = _build_client()
    op_tok = harness.mint_token("usr_operator")
    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-B-10",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=2,
        temporal_workflow_id="cmd-disconnect-wf-10",
        now_utc=now,
    ).unwrap()
    cmd_repo.batches[batch.id] = batch
    ops_store.device_command_batches[batch.id] = batch

    listed = client.get(
        "/api/v1/energy/command-batches",
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert listed.status_code == 200
    assert listed.json()["total_count"] == 1

    cancelled = client.post(
        f"/api/v1/energy/command-batches/{batch.id}/cancel",
        json={"reason": "Emergency storm halt"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert cancelled.status_code == 200
    assert cancelled.json()["signal_delivered"] is True
    assert dispatcher.signals == [
        (
            "cmd-disconnect-wf-10",
            "cancel_batch",
            {"reason": "Emergency storm halt", "requested_by": "usr_operator"},
        )
    ]
    assert any(
        e.action == EnergyAuditAction.DISCONNECT_BATCH_CANCEL.value for e in ops_store.audit_entries
    )

    terminal_batch = batch.transition(
        status=DeviceCommandBatchStatus.COMPLETED,
        succeeded_count=2,
        completed_at_utc=now + timedelta(minutes=1),
    ).unwrap()
    cmd_repo.batches[batch.id] = terminal_batch
    conflict = client.post(
        f"/api/v1/energy/command-batches/{batch.id}/cancel",
        json={"reason": "Too late"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert conflict.status_code == 409


@pytest.mark.unit
def test_data_explorer_exposes_device_commands_detail() -> None:
    client, harness, ops_store, _, _, _ = _build_client()
    viewer_tok = harness.mint_token("usr_viewer")
    now = datetime.now(UTC)

    raw_bytes = json.dumps({"batch_id": "MDM-EXP-1"}).encode()
    raw_ev = RawEventAudit.received(
        source_system="oracle_mdm",
        event_type="meter.remote_disconnect",
        payload_sha256=hashlib.sha256(raw_bytes).hexdigest(),
        payload_bytes=len(raw_bytes),
        received_at_utc=now,
        request_payload_json={"batch_id": "MDM-EXP-1"},
    ).unwrap()
    ops_store.raw_events[raw_ev.id] = raw_ev

    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-EXP-1",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=4),
        total_count=1,
        temporal_workflow_id="wf-exp-1",
        raw_event_id=raw_ev.id,
        now_utc=now,
    ).unwrap()
    ops_store.device_command_batches[batch.id] = batch

    cmd = (
        DeviceCommand.create(
            batch_id=batch.id,
            external_command_id="EXT-CMD-1",
            meter_serial="MTR-9001",
            account_number="ACC-9001",
            expires_at_utc=now + timedelta(hours=4),
        )
        .unwrap()
        .mark_terminal(
            status=DeviceCommandStatus.SUCCEEDED,
            reason_code=DisconnectReasonCode.HES_DISCONNECTED,
            detail="Contactor opened",
            completed_at_utc=now + timedelta(seconds=5),
            dispatched_at_utc=now + timedelta(seconds=1),
            hes_vendor="landis_gyr",
            hes_transport=CommandTransport.REST,
            hes_dispatch_mode=HesDispatchMode.SYNC_TERMINAL,
            rule_evaluation_json={"meter_serial": "MTR-9001", "effective_life_support": False},
        )
        .unwrap()
    )
    ops_store.device_commands[cmd.id] = cmd

    entities = client.get(
        "/api/v1/data/entities",
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert entities.status_code == 200
    entity_keys = {e["entity_key"]: e["total_count"] for e in entities.json()["entities"]}
    assert entity_keys["device_commands"] == 1

    records = client.get(
        "/api/v1/data/entities/device_commands/records",
        params={"q": "MTR-9001"},
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert records.status_code == 200
    assert records.json()["total_count"] == 1
    assert records.json()["rows"][0]["meter_serial"] == "MTR-9001"

    detail = client.get(
        f"/api/v1/data/entities/device_commands/records/{cmd.id}",
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert detail.status_code == 200
    detail_body = detail.json()
    assert detail_body["pii_masked"] is True
    assert detail_body["data"]["outcome_reason_code"] == "HES_DISCONNECTED"
    assert detail_body["data"]["account_number"] is None
    assert detail_body["data"]["rule_evaluation_json"] is None
    assert detail_body["lineage"]["workflow_id"] == "wf-exp-1"
    assert detail_body["lineage"]["raw_event"]["id"] == raw_ev.id
    assert detail_body["lineage"]["raw_event"]["request_payload_json"] is None

    pii_tok = harness.mint_token("usr_replay_admin")
    unmasked_detail = client.get(
        f"/api/v1/data/entities/device_commands/records/{cmd.id}",
        headers={"Authorization": f"Bearer {pii_tok}"},
    )
    assert unmasked_detail.status_code == 200
    unmasked_body = unmasked_detail.json()
    assert unmasked_body["pii_masked"] is False
    assert unmasked_body["data"]["account_number"] == "ACC-9001"
    assert unmasked_body["data"]["rule_evaluation_json"]["meter_serial"] == "MTR-9001"
    assert unmasked_body["lineage"]["raw_event"]["request_payload_json"] == {
        "batch_id": "MDM-EXP-1"
    }
    assert any(
        e.action == PlatformAuditAction.PII_RECORD_VIEW.value and e.resource_id == cmd.id
        for e in ops_store.audit_entries
    )


@pytest.mark.unit
def test_policies_router_resolves_by_id_or_key() -> None:
    client, harness, _, _, _, _ = _build_client()
    viewer_tok = harness.mint_token("usr_viewer")
    op_tok = harness.mint_token("usr_operator")
    admin_tok = harness.mint_token("usr_replay_admin")

    created = client.post(
        "/api/v1/policies",
        json={
            "policy_key": "lookup_policy",
            "name": "Lookup Policy",
            "policy_type": ENERGY_REMOTE_DISCONNECT_POLICY_TYPE,
            "config_json": {"iana_timezone": "Asia/Kolkata"},
            "reason": "Seed lookup policy",
        },
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert created.status_code == 201
    policy_id = created.json()["id"]

    by_id = client.get(
        f"/api/v1/policies/{policy_id}",
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert by_id.status_code == 200
    assert by_id.json()["policy_key"] == "lookup_policy"

    by_key = client.get(
        "/api/v1/policies/lookup_policy",
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert by_key.status_code == 200
    assert by_key.json()["id"] == policy_id

    assert (
        client.get(
            "/api/v1/policies/pol_does_not_exist",
            headers={"Authorization": f"Bearer {viewer_tok}"},
        ).status_code
        == 404
    )
    assert (
        client.put(
            "/api/v1/policies/pol_does_not_exist",
            json={"name": "Nope", "reason": "Test missing policy"},
            headers={"Authorization": f"Bearer {op_tok}"},
        ).status_code
        == 404
    )
    assert (
        client.delete(
            "/api/v1/policies/pol_does_not_exist",
            params={"reason": "Test missing policy"},
            headers={"Authorization": f"Bearer {admin_tok}"},
        ).status_code
        == 404
    )


@pytest.mark.unit
def test_policies_router_rejects_invalid_config_or_missing_reason() -> None:
    client, harness, _, _, _, _ = _build_client()
    op_tok = harness.mint_token("usr_operator")

    bad_cfg = client.post(
        "/api/v1/policies",
        json={
            "policy_key": "bad_policy",
            "name": "Bad Policy",
            "policy_type": ENERGY_REMOTE_DISCONNECT_POLICY_TYPE,
            "config_json": {"iana_timezone": "Invalid/Timezone"},
            "reason": "Invalid tz test",
        },
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert bad_cfg.status_code == 422

    missing_reason = client.post(
        "/api/v1/policies",
        json={
            "policy_key": "no_reason_policy",
            "name": "No Reason Policy",
            "policy_type": ENERGY_REMOTE_DISCONNECT_POLICY_TYPE,
            "config_json": {"iana_timezone": "UTC"},
        },
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert missing_reason.status_code == 422


@pytest.mark.unit
def test_policies_router_returns_503_when_unavailable() -> None:
    _, harness, _, _, _, _ = _build_client()
    viewer_tok = harness.mint_token("usr_viewer")
    op_tok = harness.mint_token("usr_operator")
    admin_tok = harness.mint_token("usr_replay_admin")
    unavail_app = create_app(
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            ops_store=InMemoryOpsStore(),
            policy_repo=None,
            policy_registry=None,
        )
    )
    unavail_client = TestClient(unavail_app)
    assert (
        unavail_client.get(
            "/api/v1/policies/types",
            headers={"Authorization": f"Bearer {viewer_tok}"},
        ).status_code
        == 503
    )
    assert (
        unavail_client.get(
            "/api/v1/policies",
            headers={"Authorization": f"Bearer {viewer_tok}"},
        ).status_code
        == 503
    )
    assert (
        unavail_client.get(
            "/api/v1/policies/pol_1",
            headers={"Authorization": f"Bearer {viewer_tok}"},
        ).status_code
        == 503
    )
    assert (
        unavail_client.post(
            "/api/v1/policies",
            json={
                "policy_key": "x_pol",
                "name": "X",
                "policy_type": ENERGY_REMOTE_DISCONNECT_POLICY_TYPE,
                "config_json": {},
                "reason": "Unavailable test",
            },
            headers={"Authorization": f"Bearer {op_tok}"},
        ).status_code
        == 503
    )
    assert (
        unavail_client.put(
            "/api/v1/policies/pol_1",
            json={"name": "Y", "reason": "Unavailable test"},
            headers={"Authorization": f"Bearer {op_tok}"},
        ).status_code
        == 503
    )
    assert (
        unavail_client.delete(
            "/api/v1/policies/pol_1",
            params={"reason": "Unavailable test"},
            headers={"Authorization": f"Bearer {admin_tok}"},
        ).status_code
        == 503
    )


@pytest.mark.unit
def test_energy_operations_router_returns_503_when_unavailable() -> None:
    _, harness, _, _, _, _ = _build_client()
    viewer_tok = harness.mint_token("usr_viewer")
    op_tok = harness.mint_token("usr_operator")
    unavail_app = create_app(
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            ops_store=InMemoryOpsStore(),
            disconnect_policy_repo=None,
            device_command_repo=None,
        )
    )
    unavail_client = TestClient(unavail_app)
    assert (
        unavail_client.get(
            "/api/v1/energy/calendar",
            headers={"Authorization": f"Bearer {viewer_tok}"},
        ).status_code
        == 503
    )
    assert (
        unavail_client.post(
            "/api/v1/energy/command-batches/dbat_1/cancel",
            json={"reason": "Unavailable test"},
            headers={"Authorization": f"Bearer {op_tok}"},
        ).status_code
        == 503
    )


@pytest.mark.unit
def test_cancel_command_batch_rejects_blank_reason_before_signalling() -> None:
    client, harness, ops_store, _, cmd_repo, dispatcher = _build_client()
    op_tok = harness.mint_token("usr_operator")
    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-B-BLANK",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="cmd-disconnect-wf-blank",
        now_utc=now,
    ).unwrap()
    cmd_repo.batches[batch.id] = batch
    ops_store.device_command_batches[batch.id] = batch

    resp = client.post(
        f"/api/v1/energy/command-batches/{batch.id}/cancel",
        json={"reason": "     "},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert resp.status_code == 422
    assert dispatcher.signals == []
    assert ops_store.audit_entries == []


@pytest.mark.unit
def test_cancel_command_batch_returns_409_when_workflow_not_running() -> None:
    client, harness, ops_store, _, cmd_repo, dispatcher = _build_client()
    dispatcher.signal_delivered = False
    op_tok = harness.mint_token("usr_operator")
    now = datetime.now(UTC)
    batch = DeviceCommandBatch.create(
        external_batch_id="MDM-B-GONE",
        source_system="oracle_mdm",
        source_transport=CommandTransport.WEBHOOK,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        response_mode=CommandResponseMode.AGGREGATED_FINAL,
        callback_transport=CommandTransport.WEBHOOK,
        expires_at_utc=now + timedelta(hours=2),
        total_count=1,
        temporal_workflow_id="cmd-disconnect-wf-gone",
        now_utc=now,
    ).unwrap()
    cmd_repo.batches[batch.id] = batch
    ops_store.device_command_batches[batch.id] = batch

    resp = client.post(
        f"/api/v1/energy/command-batches/{batch.id}/cancel",
        json={"reason": "Emergency storm halt"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert resp.status_code == 409
    assert resp.json()["detail"]["code"] == "COMMAND_BATCH_WORKFLOW_NOT_RUNNING"


@pytest.mark.unit
def test_delivery_contains_device_command_isolates_sibling_meters() -> None:
    now = datetime.now(UTC)
    cmd_a = DeviceCommand.create(
        batch_id="dbat_1",
        external_command_id="EXT-A",
        meter_serial="MTR-A",
        account_number="ACC-A",
        expires_at_utc=now + timedelta(hours=1),
    ).unwrap()
    cmd_b = DeviceCommand.create(
        batch_id="dbat_1",
        external_command_id="EXT-B",
        meter_serial="MTR-B",
        account_number="ACC-B",
        expires_at_utc=now + timedelta(hours=1),
    ).unwrap()

    def _entry(
        payload: JsonDict | None,
        *,
        source_ref_id: str = "dbat_1",
        suffix: str = "1",
    ) -> DeliveryLedgerEntry:
        return DeliveryLedgerEntry.in_flight(
            idempotency_key=f"idem-{suffix}",
            target_system="mdm",
            transport=DeliveryTransport.REST,
            source_ref_type=DeliverySourceRefType.DEVICE_COMMAND_BATCH,
            source_ref_id=source_ref_id,
            payload_sha256="a" * 64,
            record_count=1,
            request_payload_json=payload,
            outbound_payload_uri="s3://audit/payload.json" if payload is None else None,
            created_at_utc=now,
        ).unwrap()

    d_a = _entry({"command_id": cmd_a.id}, suffix="a")
    d_b = _entry({"command_id": cmd_b.id}, suffix="b")
    d_batch_ab = _entry(
        {"commands": [{"command_id": cmd_a.id}, {"command_id": cmd_b.id}]}, suffix="ab"
    )
    d_batch_b = _entry({"commands": [{"command_id": cmd_b.id}]}, suffix="b_only")
    d_ambiguous = _entry({"batch_id": "dbat_1"}, suffix="amb")
    d_none = _entry(None, suffix="none")

    assert (
        _delivery_contains_device_command(
            d_a,
            command_id=cmd_a.id,
            external_command_id=cmd_a.external_command_id,
            hes_delivery_ledger_id=None,
            mdm_callback_delivery_id=None,
        )
        is True
    )
    assert (
        _delivery_contains_device_command(
            d_b,
            command_id=cmd_a.id,
            external_command_id=cmd_a.external_command_id,
            hes_delivery_ledger_id=None,
            mdm_callback_delivery_id=None,
        )
        is False
    )
    assert (
        _delivery_contains_device_command(
            d_batch_ab,
            command_id=cmd_a.id,
            external_command_id=cmd_a.external_command_id,
            hes_delivery_ledger_id=None,
            mdm_callback_delivery_id=None,
        )
        is True
    )
    assert (
        _delivery_contains_device_command(
            d_batch_b,
            command_id=cmd_a.id,
            external_command_id=cmd_a.external_command_id,
            hes_delivery_ledger_id=None,
            mdm_callback_delivery_id=None,
        )
        is False
    )
    assert (
        _delivery_contains_device_command(
            d_ambiguous,
            command_id=cmd_a.id,
            external_command_id=cmd_a.external_command_id,
            hes_delivery_ledger_id=None,
            mdm_callback_delivery_id=None,
        )
        is False
    )
    assert (
        _delivery_contains_device_command(
            d_none,
            command_id=cmd_a.id,
            external_command_id=cmd_a.external_command_id,
            hes_delivery_ledger_id=d_none.id,
            mdm_callback_delivery_id=None,
        )
        is True
    )
