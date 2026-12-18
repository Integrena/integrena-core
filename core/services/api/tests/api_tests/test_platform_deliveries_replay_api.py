"""Layer-1 API tests for /api/v1/deliveries*, /api/v1/pipelines, /api/v1/replay/*, and /api/v1/audit-log."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from api import (
    PipelineStageStatusDto,
    PipelineWithLiveMetricsDto,
    create_app,
)
from audit import OperatorAuditEntry, PlatformAuditAction
from config import RuntimeSettings
from connections import PipelineEdge, PipelineGraphSpec, PipelineStageNode
from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus, DeliveryTransport

from ._fakes import (
    FakePipelineCatalog,
    FakeReplayCoordinator,
    InMemoryPlatformOpsStore,
    OidcTestHarness,
    build_test_runtime,
)


def _sample_deliveries() -> tuple[DeliveryLedgerEntry, DeliveryLedgerEntry]:
    now = datetime(2026, 12, 15, 10, 0, 0, tzinfo=UTC)
    failed = DeliveryLedgerEntry(
        id="ig_dlv_plat_fail",
        idempotency_key="idem:plat:fail",
        target_system="erp_core",
        transport=DeliveryTransport.REST,
        source_ref_type="BATCH",
        source_ref_id="bat-1",
        correlation_id="corr-plat-1",
        status=DeliveryStatus.FAILED,
        attempt_count=2,
        http_status_code=503,
        payload_sha256="a" * 64,
        outbound_payload_uri="silver/erp/bat-1.parquet",
        record_count=42,
        request_payload_json={"account": "ACCT-100"},
        response_payload_json={"error": "upstream timeout"},
        created_at_utc=now - timedelta(minutes=30),
        updated_at_utc=now - timedelta(minutes=25),
    )
    delivered = DeliveryLedgerEntry(
        id="ig_dlv_plat_ok",
        idempotency_key="idem:plat:ok",
        target_system="warehouse",
        transport=DeliveryTransport.REST,
        source_ref_type="BATCH",
        source_ref_id="bat-2",
        correlation_id="corr-plat-2",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        http_status_code=200,
        external_ack_id="ack-plat-2",
        payload_sha256="b" * 64,
        record_count=10,
        created_at_utc=now - timedelta(minutes=10),
        updated_at_utc=now - timedelta(minutes=10),
        delivered_at_utc=now - timedelta(minutes=10),
    )
    return failed, delivered


def _build_platform_client() -> tuple[
    TestClient, OidcTestHarness, InMemoryPlatformOpsStore, FakeReplayCoordinator
]:
    harness = OidcTestHarness()
    failed, delivered = _sample_deliveries()
    store = InMemoryPlatformOpsStore(deliveries=(failed, delivered))
    store.audit_entries.append(
        OperatorAuditEntry.create(
            actor_subject="usr_replay_admin",
            action=PlatformAuditAction.POLICY_UPDATE.value,
            resource_type="policy",
            resource_id="pol_seed_1",
            reason="Seeded audit entry",
        )
    )
    replay_coord = FakeReplayCoordinator()
    spec = PipelineGraphSpec(
        pipeline_id="platform_ingest",
        name="Platform Ingestion Pipeline",
        stages=(
            PipelineStageNode(stage_id="ingest", label="Ingest", kind="INGEST"),
            PipelineStageNode(stage_id="deliver", label="Deliver", kind="EGRESS"),
        ),
        edges=(PipelineEdge(source_stage_id="ingest", target_stage_id="deliver"),),
    )
    catalog = FakePipelineCatalog(
        items=(
            PipelineWithLiveMetricsDto(
                spec=spec,
                stage_metrics=(
                    PipelineStageStatusDto(stage_id="ingest", processed_24h=120, failed_24h=2),
                    PipelineStageStatusDto(stage_id="deliver", processed_24h=118, failed_24h=1),
                ),
            ),
        )
    )
    runtime = build_test_runtime(
        harness=harness,
        platform_ops_store=store,
        replay_coordinator=replay_coord,
        pipeline_catalog=catalog,
    )
    app = create_app(
        settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=runtime,
        manifests=(),
    )
    return TestClient(app), harness, store, replay_coord


@pytest.mark.unit
def test_platform_deliveries_list_filters_detail() -> None:
    client, harness, _store, _coord = _build_platform_client()
    viewer_h = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    admin_h = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}

    all_resp = client.get("/api/v1/deliveries", headers=viewer_h)
    assert all_resp.status_code == 200
    assert all_resp.json()["total_count"] == 2

    filtered = client.get(
        "/api/v1/deliveries",
        params={"target_system": "erp_core", "status": "FAILED"},
        headers=viewer_h,
    )
    assert filtered.status_code == 200
    assert filtered.json()["total_count"] == 1
    assert filtered.json()["items"][0]["id"] == "ig_dlv_plat_fail"

    masked_detail = client.get("/api/v1/deliveries/ig_dlv_plat_fail", headers=viewer_h)
    assert masked_detail.status_code == 200
    assert masked_detail.json()["request_payload_json"] is None

    unmasked_detail = client.get("/api/v1/deliveries/ig_dlv_plat_fail", headers=admin_h)
    assert unmasked_detail.status_code == 200
    assert unmasked_detail.json()["request_payload_json"] == {"account": "ACCT-100"}


@pytest.mark.unit
def test_platform_delivery_replay_requires_admin_audits_idempotently() -> None:
    client, harness, store, coord = _build_platform_client()
    viewer_h = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    admin_h = {
        "Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}",
        "Idempotency-Key": "idem-dlv-replay-1",
    }

    assert (
        client.post(
            "/api/v1/deliveries/ig_dlv_plat_fail/replay",
            json={"reason": "INC-10"},
            headers=viewer_h,
        ).status_code
        == 403
    )

    first = client.post(
        "/api/v1/deliveries/ig_dlv_plat_fail/replay",
        json={"reason": "INC-10: downstream recovered"},
        headers=admin_h,
    )
    assert first.status_code == 202
    assert first.json()["was_idempotency_hit"] is False
    assert len(coord.executed) == 1

    second = client.post(
        "/api/v1/deliveries/ig_dlv_plat_fail/replay",
        json={"reason": "INC-10: downstream recovered"},
        headers=admin_h,
    )
    assert second.status_code == 202
    assert second.json()["was_idempotency_hit"] is True
    assert second.json()["replay_id"] == first.json()["replay_id"]
    assert any(e.resource_id == "ig_dlv_plat_fail" for e in store.audit_entries)


@pytest.mark.unit
def test_platform_pipelines_replay_preview_execute_audit_log() -> None:
    client, harness, store, coord = _build_platform_client()
    viewer_h = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    op_h = {"Authorization": f"Bearer {harness.mint_token('usr_operator')}"}
    admin_h = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}
    auditor_h = {"Authorization": f"Bearer {harness.mint_token('usr_auditor')}"}

    pipes = client.get("/api/v1/pipelines", headers=viewer_h)
    assert pipes.status_code == 200
    assert len(pipes.json()["items"]) == 1
    assert pipes.json()["items"][0]["pipeline_id"] == "platform_ingest"
    assert pipes.json()["items"][0]["stages"][0]["processed_24h"] == 120

    preview = client.post(
        "/api/v1/replay/preview",
        json={"target_stage": "STAGE_1_BRONZE_RAW", "target_id": "bat-1"},
        headers=op_h,
    )
    assert preview.status_code == 200
    assert preview.json()["total_record_count"] == 98

    executed = client.post(
        "/api/v1/replay/execute",
        json={
            "target_stage": "STAGE_1_BRONZE_RAW",
            "target_id": "bat-1",
            "reason": "INC-22: re-ingest batch",
            "idempotency_key": "idem-stage-1",
        },
        headers=admin_h,
    )
    assert executed.status_code == 202
    assert executed.json()["status"] == "COMPLETED"
    assert len(coord.executed) == 1

    assert client.get("/api/v1/audit-log", headers=viewer_h).status_code == 403
    audit_resp = client.get(
        "/api/v1/audit-log",
        params={"actor_subject": "usr_replay_admin"},
        headers=auditor_h,
    )
    assert audit_resp.status_code == 200
    assert audit_resp.json()["total_count"] == len(store.audit_entries)
    assert audit_resp.json()["total_count"] >= 2
