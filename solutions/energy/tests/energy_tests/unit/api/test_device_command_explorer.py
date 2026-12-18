"""API and matcher tests for Device Commands Data Explorer detail and sibling-meter isolation."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta

import pytest

from audit import PlatformAuditAction, RawEventAudit
from delivery_ledger import DeliveryLedgerEntry, DeliveryTransport
from energy.api.ops_matchers import delivery_contains_device_command
from energy.entities.models import (
    CommandResponseMode,
    CommandTransport,
    DeliverySourceRefType,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectReasonCode,
    HesDispatchMode,
)
from seedwork import JsonDict

from ._energy_fakes import build_energy_operations_client


@pytest.mark.unit
def test_data_explorer_exposes_device_commands_detail() -> None:
    client, harness, energy_store, platform_store, _, _, _ = build_energy_operations_client()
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
    energy_store.raw_events[raw_ev.id] = raw_ev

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
    energy_store.device_command_batches[batch.id] = batch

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
    energy_store.device_commands[cmd.id] = cmd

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
        for e in platform_store.audit_entries
    )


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
        delivery_contains_device_command(
            d_a,
            command_id=cmd_a.id,
            external_command_id=cmd_a.external_command_id,
            hes_delivery_ledger_id=None,
            mdm_callback_delivery_id=None,
        )
        is True
    )
    assert (
        delivery_contains_device_command(
            d_b,
            command_id=cmd_a.id,
            external_command_id=cmd_a.external_command_id,
            hes_delivery_ledger_id=None,
            mdm_callback_delivery_id=None,
        )
        is False
    )
    assert (
        delivery_contains_device_command(
            d_batch_ab,
            command_id=cmd_a.id,
            external_command_id=cmd_a.external_command_id,
            hes_delivery_ledger_id=None,
            mdm_callback_delivery_id=None,
        )
        is True
    )
    assert (
        delivery_contains_device_command(
            d_batch_b,
            command_id=cmd_a.id,
            external_command_id=cmd_a.external_command_id,
            hes_delivery_ledger_id=None,
            mdm_callback_delivery_id=None,
        )
        is False
    )
    assert (
        delivery_contains_device_command(
            d_ambiguous,
            command_id=cmd_a.id,
            external_command_id=cmd_a.external_command_id,
            hes_delivery_ledger_id=None,
            mdm_callback_delivery_id=None,
        )
        is False
    )
    assert (
        delivery_contains_device_command(
            d_none,
            command_id=cmd_a.id,
            external_command_id=cmd_a.external_command_id,
            hes_delivery_ledger_id=d_none.id,
            mdm_callback_delivery_id=None,
        )
        is True
    )
