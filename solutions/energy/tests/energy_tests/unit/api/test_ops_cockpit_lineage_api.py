"""Lineage search, diagnosis, and workflow-ID derivation tests for Energy Operations Cockpit."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus, DeliveryTransport
from energy.api.delivery_resolver import EnergyDeliveryWorkflowIdResolver
from energy.entities.models import (
    DeliverySourceRefType,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
)

from ._energy_fakes import EnergyCockpitEnv, build_energy_cockpit_app


@pytest.fixture
def cockpit_env() -> EnergyCockpitEnv:
    return build_energy_cockpit_app()


@pytest.mark.unit
def test_lineage_search_cross_links_correlation_service_point(
    cockpit_env: EnergyCockpitEnv,
) -> None:
    client, harness, _energy_store, _platform_store, _temporal = cockpit_env
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    lineage = client.get("/api/v1/lineage/search?q=corr-mdm-100", headers=headers)
    assert lineage.status_code == 200
    l_body = lineage.json()
    assert l_body["diagnosis"]["severity"] == "ERROR"
    assert l_body["extraction_job_id"] == "ig_job_001"
    assert len(l_body["deliveries"]) == 1
    assert len(l_body["traces"]) == 1

    sp_lineage = client.get("/api/v1/lineage/search?q=SP-100", headers=headers)
    assert sp_lineage.status_code == 200
    assert sp_lineage.json()["meter_asset"]["meter_serial"] == "M-100"
    assert len(sp_lineage.json()["meter_event_ids"]) == 1


@pytest.mark.unit
def test_escalation_delivery_workflow_id_preserves_workflow_id_directly() -> None:
    now = datetime.now(UTC)
    esc_dlv = DeliveryLedgerEntry(
        id="ig_dlv_esc_1",
        idempotency_key="oms:esc:wf-esc-1:feeder:FDR-1:abcd1234",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER,
        source_ref_id="FDR-1",
        correlation_id="outage-escalation-sweep:2026-12-08T12:00:00+00:00",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        payload_sha256="a" * 64,
        record_count=3,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
    )
    resolver = EnergyDeliveryWorkflowIdResolver()
    assert (
        resolver.derive_workflow_id(esc_dlv) == "outage-escalation-sweep:2026-12-08T12:00:00+00:00"
    )

    rt_dlv = DeliveryLedgerEntry(
        id="ig_dlv_rt_1",
        idempotency_key="oms:rt:feeder:FDR-1:abcd1234",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER,
        source_ref_id="FDR-1",
        correlation_id="batchhash123",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        payload_sha256="b" * 64,
        record_count=3,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
    )
    assert resolver.derive_workflow_id(rt_dlv) == "stream-outage_telemetry-batchhash123"

    replay_dlv = DeliveryLedgerEntry(
        id="ig_dlv_replay_1",
        idempotency_key="oms:rt:feeder:FDR-1:replay123",
        target_system="oms",
        transport=DeliveryTransport.REST,
        source_ref_type=DeliverySourceRefType.METER_EVENT_CLUSTER,
        source_ref_id="FDR-1",
        correlation_id="wf-replay-01J9TEST",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        payload_sha256="c" * 64,
        record_count=1,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
    )
    assert resolver.derive_workflow_id(replay_dlv) == "wf-replay-01J9TEST"


@pytest.mark.unit
def test_lineage_diagnosis_reports_healthy_for_resolved_meter_events(
    cockpit_env: EnergyCockpitEnv,
) -> None:
    now = datetime.now(UTC)
    resolved_ev = MeterEvent.create(
        external_event_id="ext-res-only-1",
        meter_serial="M-RES-1",
        hes_vendor="landis_gyr",
        event_category=MeterEventCategory.OUTAGE,
        severity=MeterEventSeverity.SINGLE_METER,
        status=MeterEventStatus.RESOLVED,
        detected_at_utc=now - timedelta(hours=2),
        resolved_at_utc=now - timedelta(hours=1),
    ).unwrap()
    client, harness, energy_store, _platform_store, _temporal = cockpit_env
    energy_store.meter_events[resolved_ev.id] = resolved_ev
    viewer_headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}

    resp = client.get("/api/v1/lineage/search?q=M-RES-1", headers=viewer_headers)
    assert resp.status_code == 200
    assert resp.json()["diagnosis"]["severity"] == "HEALTHY"
    assert resp.json()["meter_event_ids"] == [resolved_ev.id]
